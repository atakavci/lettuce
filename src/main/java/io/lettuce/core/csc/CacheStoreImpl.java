/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.internal.LettuceAssert;

/**
 * Implementation of {@link CacheStore}: the store of one outermost connection. The application uses it through
 * {@link ClientSideCache}. The client uses it through {@link CacheStore}: {@link CachingChannelWriter} looks requests up and
 * reserves placeholders at dispatch, and the wire layer fills and invalidates it.
 * <p>
 * A read reserves a placeholder at dispatch and fills it at the wire, on another thread; one lock guards the store.
 * <p>
 * This class is part of the internal API.
 *
 * @param <K> Key type.
 * @param <V> Value type.
 * @since 8.0
 */
final class CacheStoreImpl<K, V> implements CacheStore<K, V> {

    private final Object lock = new Object();

    private final Map<CacheKey, CacheEntry> entries = new HashMap<>();

    private final Map<ByteBuffer, Set<CacheKey>> redisKeyIndex = new HashMap<>();

    private final CacheStatistics statistics = new CacheStatistics();

    private final RedisCodec<K, V> codec;

    private final int maxEntries;

    private final EvictionPolicy evictionPolicy;

    // guarded by lock
    private int stored;

    // guarded by lock
    private long reservationSequence;

    CacheStoreImpl(RedisCodec<K, V> codec, int maxEntries, EvictionPolicy evictionPolicy) {
        this.codec = codec;
        this.maxEntries = maxEntries;
        this.evictionPolicy = evictionPolicy;
    }

    /**
     * Create the store of one outermost connection.
     *
     * @param options the caching options, must not be {@code null}.
     * @param codec the codec of the owning connection, must not be {@code null}.
     * @param <K> Key type.
     * @param <V> Value type.
     * @return a new, empty cache.
     */
    public static <K, V> CacheStoreImpl<K, V> create(ClientSideCachingOptions options, RedisCodec<K, V> codec) {

        LettuceAssert.notNull(options, "ClientSideCachingOptions must not be null");
        LettuceAssert.notNull(codec, "RedisCodec must not be null");

        EvictionPolicy evictionPolicy = options.getEvictionPolicy().get();
        LettuceAssert.notNull(evictionPolicy, "EvictionPolicy must not be null");

        return new CacheStoreImpl<>(codec, options.getMaxEntries(), evictionPolicy);
    }

    @Override
    public void flush() {

        synchronized (lock) {
            entries.clear();
            redisKeyIndex.clear();
            stored = 0;
            evictionPolicy.onClear();
        }
    }

    @Override
    public void evictByRedisKey(K key) {

        LettuceAssert.notNull(key, "Key must not be null");
        evictByEncodedRedisKey(codec.encodeKey(key));
    }

    @Override
    public void evictByRedisKey(Iterable<K> keys) {

        LettuceAssert.notNull(keys, "Keys must not be null");
        for (K key : keys) {
            evictByRedisKey(key);
        }
    }

    @Override
    public int size() {

        synchronized (lock) {
            return stored;
        }
    }

    @Override
    public CacheStatistics statistics() {
        return statistics;
    }

    @Override
    public void evict(CacheKey key) {

        synchronized (lock) {
            CacheEntry entry = entries.get(key);
            if (entry != null) {
                remove(entry);
            }
        }
    }

    @Override
    public byte[] lookup(CacheKey key) {

        synchronized (lock) {

            CacheEntry entry = entries.get(key);
            if (entry == null || entry.isPlaceholder()) {
                statistics.miss();
                return null;
            }

            evictionPolicy.onAccess(key);
            statistics.hit();
            return entry.getReply();
        }
    }

    @Override
    public long reserve(CacheKey key, List<ByteBuffer> redisKeys) {

        synchronized (lock) {

            long reservation = ++reservationSequence;
            CacheEntry entry = entries.get(key);

            if (entry == null) {

                List<ByteBuffer> indexKeys = new ArrayList<>(redisKeys.size());
                for (ByteBuffer redisKey : redisKeys) {
                    indexKeys.add(copy(redisKey));
                }

                entry = new CacheEntry(key, indexKeys);
                entries.put(key, entry);

                for (ByteBuffer indexKey : indexKeys) {
                    redisKeyIndex.computeIfAbsent(indexKey, it -> new HashSet<>(2)).add(key);
                }
            }

            if (entry.isPlaceholder()) {
                entry.reserve(reservation);
            }

            return reservation;
        }
    }

    @Override
    public void fill(CacheKey key, long reservation, byte[] reply) {

        synchronized (lock) {

            CacheEntry entry = entries.get(key);
            if (entry == null) {
                return;
            }

            if (!entry.isPlaceholder()) {
                statistics.redundantFill();
                return;
            }

            if (!entry.release(reservation)) {
                return;
            }

            if (stored >= maxEntries && !evictOne()) {

                statistics.evictionFailure();
                if (!entry.hasReservations()) {
                    remove(entry);
                }
                return;
            }

            entry.store(reply);
            stored++;
            evictionPolicy.onInsert(key, reply.length);
        }
    }

    @Override
    public void release(CacheKey key, long reservation) {

        synchronized (lock) {

            CacheEntry entry = entries.get(key);
            if (entry == null || !entry.isPlaceholder()) {
                return;
            }

            if (entry.release(reservation) && !entry.hasReservations()) {
                remove(entry);
            }
        }
    }

    @Override
    public void evictByEncodedRedisKey(ByteBuffer redisKey) {

        LettuceAssert.notNull(redisKey, "Key must not be null");

        synchronized (lock) {

            Set<CacheKey> keys = redisKeyIndex.get(redisKey);
            if (keys == null) {
                return;
            }

            for (CacheKey key : new ArrayList<>(keys)) {
                CacheEntry entry = entries.get(key);
                if (entry != null) {
                    remove(entry);
                }
            }
        }
    }

    @Override
    public void recordRefusedPrefix() {
        statistics.refusedPrefix();
    }

    /**
     * Drop the entry the eviction policy names. Must be called under the lock.
     *
     * @return {@code false} if the policy named no stored entry.
     */
    private boolean evictOne() {

        CacheKey victim = evictionPolicy.selectVictim();
        CacheEntry victimEntry = victim == null ? null : entries.get(victim);

        if (victimEntry == null || victimEntry.isPlaceholder()) {
            return false;
        }

        remove(victimEntry);
        statistics.eviction();
        return true;
    }

    /**
     * Remove an entry or placeholder and its index records. Must be called under the lock.
     */
    private void remove(CacheEntry entry) {

        entries.remove(entry.key);

        for (ByteBuffer redisKey : entry.redisKeys) {

            Set<CacheKey> keys = redisKeyIndex.get(redisKey);
            if (keys != null) {
                keys.remove(entry.key);
                if (keys.isEmpty()) {
                    redisKeyIndex.remove(redisKey);
                }
            }
        }

        if (!entry.isPlaceholder()) {
            stored--;
            evictionPolicy.onRemove(entry.key);
        }
    }

    private static ByteBuffer copy(ByteBuffer source) {

        ByteBuffer duplicate = source.duplicate();
        byte[] bytes = new byte[duplicate.remaining()];
        duplicate.get(bytes);
        return ByteBuffer.wrap(bytes);
    }

}
