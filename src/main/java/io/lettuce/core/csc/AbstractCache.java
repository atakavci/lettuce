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
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.internal.LettuceAssert;

/**
 * Base class of every {@link Cache} the client works with. It keeps one {@link CacheEntry} for each request it knows, indexes
 * the entries by the Redis keys their requests name, counts into its {@link CacheStatistics} and calls the
 * {@link EvictionPolicy}. The raw replies themselves are kept in a {@link CacheStorage}.
 * <p>
 * An application that wants a cache of its own extends this class and returns it from its {@link CacheFactory}. A subclass
 * builds the entries of the cache in {@link #buildEntry(CacheKey)}. It can override every method of {@link Cache}. An override
 * of a method that drops replies ({@code delete}, {@code deleteByRedisKey}, {@code deleteByEncodedRedisKey}, {@link #flush()})
 * must call the method it overrides: the client relies on it to forget the reads that are in flight for the requests concerned.
 * <p>
 * This class is thread-safe. One lock guards the entries, the index and the calls to the storage and to the policy, except for
 * the lookups of the entries this cache hands out.
 *
 * @param <K> Key type.
 * @since 8.0
 * @see CacheFactory
 */
public abstract class AbstractCache<K> implements Cache<K> {

    private final Object lock = new Object();

    // every request this cache knows: the ones a reply is stored for and the ones that are being read. Guarded by lock.
    private final Map<CacheKey, CacheEntry> entries = new HashMap<>();

    // guarded by lock
    private final Map<ByteBuffer, Set<CacheKey>> redisKeyIndex = new HashMap<>();

    private final CacheStatistics statistics = new CacheStatistics();

    private final RedisCodec<K, ?> codec;

    private final int maxSize;

    private final CacheStorage storage;

    private final EvictionPolicy evictionPolicy;

    // guarded by lock
    private long reservationSequence;

    /**
     * Create a new cache.
     *
     * @param codec the codec of the connection, must not be {@code null}. It encodes the keys of
     *        {@link #deleteByRedisKey(Object)}.
     * @param maxSize the maximum number of stored replies; the eviction policy reads it from this cache and enforces it.
     * @param evictionPolicySupplier the function creating the eviction policy of this cache, must not be {@code null}. It is
     *        called with this cache, which it may keep but must not call.
     * @param storage where this cache keeps its replies, must not be {@code null}.
     */
    protected AbstractCache(RedisCodec<K, ?> codec, int maxSize, Function<Cache<?>, EvictionPolicy> evictionPolicySupplier,
            CacheStorage storage) {

        LettuceAssert.notNull(codec, "RedisCodec must not be null");
        LettuceAssert.notNull(evictionPolicySupplier, "EvictionPolicy function must not be null");
        LettuceAssert.notNull(storage, "CacheStorage must not be null");

        this.codec = codec;
        this.maxSize = maxSize;
        this.storage = storage;
        this.evictionPolicy = evictionPolicySupplier.apply(this);

        LettuceAssert.notNull(this.evictionPolicy, "EvictionPolicy must not be null");
    }

    @Override
    public CacheEntry get(CacheKey key) {

        LettuceAssert.notNull(key, "CacheKey must not be null");

        synchronized (lock) {

            CacheEntry entry = entries.get(key);

            if (entry == null || !entry.isValid()) {

                if (entry != null && !entry.getKey().isReserved()) {
                    // the storage dropped the reply on its own
                    forget(key);
                    evictionPolicy.reset(key);
                }

                statistics.miss();
                return null;
            }

            evictionPolicy.touch(key);
            statistics.hit();
            return entry;
        }
    }

    @Override
    public CacheEntry set(CacheKey key, byte[] reply) {

        LettuceAssert.notNull(key, "CacheKey must not be null");
        LettuceAssert.notNull(reply, "Reply must not be null");

        synchronized (lock) {

            CacheEntry entry = entry(key);

            storage.put(key, reply);
            evictionPolicy.touch(key);
            evictDue();

            // not valid if the policy evicted the reply right away
            return entry;
        }
    }

    @Override
    public boolean hasCacheKey(CacheKey key) {

        LettuceAssert.notNull(key, "CacheKey must not be null");

        synchronized (lock) {
            return storage.get(key) != null;
        }
    }

    @Override
    public CacheEntry delete(CacheKey key) {

        LettuceAssert.notNull(key, "CacheKey must not be null");

        synchronized (lock) {

            CacheEntry entry = entries.get(key);

            if (!remove(key)) {
                return null;
            }

            return entry != null ? entry : buildEntry(key);
        }
    }

    @Override
    public boolean deleteByEncodedRedisKey(ByteBuffer redisKey) {

        LettuceAssert.notNull(redisKey, "Redis key must not be null");

        synchronized (lock) {

            Set<CacheKey> keys = redisKeyIndex.get(redisKey);
            if (keys == null) {
                return false;
            }

            boolean deleted = false;

            for (CacheKey key : new ArrayList<>(keys)) {
                deleted |= remove(key);
            }

            return deleted;
        }
    }

    @Override
    public boolean deleteByRedisKey(K key) {

        LettuceAssert.notNull(key, "Key must not be null");

        return deleteByEncodedRedisKey(codec.encodeKey(key));
    }

    @Override
    public int flush() {

        synchronized (lock) {

            int flushed = storage.size();

            for (CacheEntry entry : entries.values()) {
                entry.getKey().releaseAll();
            }

            storage.clear();
            entries.clear();
            redisKeyIndex.clear();
            evictionPolicy.resetAll();

            return flushed;
        }
    }

    @Override
    public int getSize() {

        synchronized (lock) {
            return storage.size();
        }
    }

    @Override
    public int getMaxSize() {
        return maxSize;
    }

    @Override
    public EvictionPolicy getEvictionPolicy() {
        return evictionPolicy;
    }

    @Override
    public CacheStatistics getStats() {
        return statistics;
    }

    /**
     * Build the entry of a request. This cache calls it when it first learns of a request, either because a reply is stored for
     * it or because it is being read, and keeps the entry for as long as it knows the request.
     *
     * @param key the request key, never {@code null}.
     * @return the entry of the request, must not be {@code null}. Its {@link CacheEntry#getKey()} must return {@code key}.
     */
    protected abstract CacheEntry buildEntry(CacheKey key);

    /**
     * Reserve the entry of a request for a read that is about to be sent. Until its reply is stored, the entry is not valid.
     *
     * @param key the request key.
     * @return the identifier of the reservation, to be passed to {@link #fill(CacheKey, long, byte[])} or
     *         {@link #release(CacheKey, long)}.
     */
    final long reserve(CacheKey key) {

        synchronized (lock) {

            long reservation = ++reservationSequence;
            entry(key).getKey().reserve(reservation);

            return reservation;
        }
    }

    /**
     * Store the raw reply of a read into the entry that read reserved. Nothing is stored if the entry is gone (invalidated or
     * flushed in the meantime) or if it does not hold the reservation of this read.
     *
     * @param key the request key.
     * @param reservation the identifier returned when the entry was reserved.
     * @param reply the raw reply bytes.
     */
    final void fill(CacheKey key, long reservation, byte[] reply) {

        synchronized (lock) {

            CacheEntry entry = entries.get(key);

            if (entry == null) {
                return;
            }

            // the reservations are kept on the key this cache knows the request by, which is not necessarily the given one
            CacheKey reserved = entry.getKey();

            if (!reserved.release(reservation)) {

                if (!reserved.isReserved() && entry.isValid()) {
                    // a concurrent read has stored the same request already
                    statistics.redundantFill();
                }
                return;
            }

            // the reply of the first read is the one that is stored; the others that reserved this entry are redundant
            reserved.releaseAll();

            // under the lock, so that no invalidation can come between the check and the call
            set(key, reply);

            if (!entry.isValid()) {
                // not kept: evicted right away, or refused by a subclass
                forget(key);
            }
        }
    }

    /**
     * Give up the reservation of a read without storing a reply.
     *
     * @param key the request key.
     * @param reservation the identifier returned when the entry was reserved.
     */
    final void release(CacheKey key, long reservation) {

        synchronized (lock) {

            CacheEntry entry = entries.get(key);

            if (entry == null) {
                return;
            }

            CacheKey reserved = entry.getKey();

            if (reserved.release(reservation) && !reserved.isReserved() && !entry.isValid()) {
                forget(key);
            }
        }
    }

    /**
     * Count a {@code CLIENT CACHING} prefix the server refused.
     */
    final void recordRefusedPrefix() {
        statistics.refusedPrefix();
    }

    /**
     * Return the entry of a request, creating and indexing it if this cache does not know the request yet. Must be called under
     * the lock.
     */
    private CacheEntry entry(CacheKey key) {

        CacheEntry entry = entries.get(key);

        if (entry == null) {

            entry = buildEntry(key);
            LettuceAssert.notNull(entry, "CacheEntry must not be null");

            entries.put(key, entry);

            for (ByteBuffer redisKey : key.getRedisKeys()) {
                redisKeyIndex.computeIfAbsent(redisKey, it -> new HashSet<>(2)).add(key);
            }
        }

        return entry;
    }

    /**
     * Drop the entries the eviction policy evicts; the policy decides whether any entry is due. Must be called under the lock.
     */
    private void evictDue() {

        CacheKey evicted;

        while ((evicted = evictionPolicy.evictNext()) != null) {

            if (!storage.remove(evicted)) {
                // not a stored entry: nothing to drop, and asking again could go on forever
                break;
            }

            // the policy stopped tracking the entry in evictNext()
            forget(evicted);
            statistics.eviction();
        }
    }

    /**
     * Remove what this cache knows of a request: the reply, the entry with the reads in flight and the index records. The
     * eviction policy is told if a reply was stored. Must be called under the lock.
     *
     * @return {@code true} if a reply was stored for the request.
     */
    private boolean remove(CacheKey key) {

        boolean removed = storage.remove(key);
        forget(key);

        if (removed) {
            evictionPolicy.reset(key);
        }

        return removed;
    }

    /**
     * Remove the entry of a request and its index records. Must be called under the lock.
     */
    private void forget(CacheKey key) {

        CacheEntry removed = entries.remove(key);

        if (removed == null) {
            return;
        }

        // the reads in flight of the request no longer store their reply
        removed.getKey().releaseAll();

        for (ByteBuffer redisKey : removed.getKey().getRedisKeys()) {

            Set<CacheKey> keys = redisKeyIndex.get(redisKey);

            if (keys != null) {

                keys.remove(key);

                if (keys.isEmpty()) {
                    redisKeyIndex.remove(redisKey);
                }
            }
        }
    }

}
