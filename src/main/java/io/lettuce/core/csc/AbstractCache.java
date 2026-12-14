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
 * Base class of every {@link Cache} the client works with. It keeps one {@link Entry} for each request it knows, indexes the
 * entries by the Redis keys their requests name, counts into its {@link CacheStatistics} and calls the {@link EvictionPolicy}.
 * It does not know where the replies are kept: that is up to the entries. An {@link Entry} keeps the reply of its request
 * itself, and a subclass of it can keep the reply anywhere else.
 * <p>
 * An application that wants a cache of its own extends this class and returns it from its {@link CacheFactory}. A subclass
 * <ul>
 * <li>counts the replies it keeps in {@link #getSize()},</li>
 * <li>can build entries of its own in {@link #buildEntry(CacheKey)}, and</li>
 * <li>drops every reply in an override of {@link #flush()} if its entries keep their replies elsewhere.</li>
 * </ul>
 * This class learns whether a reply is kept for a request from {@link CacheEntry#isValid()} only.
 * <p>
 * A single reply that leaves the cache passes {@link #delete(CacheKey)}: this class calls it for each request an invalidation
 * or an eviction drops. All replies leave at once in {@link #flush()}, which does not call {@code delete}. A subclass can
 * override every method of {@link Cache}. An override of a method that drops replies ({@code delete}, {@code deleteByRedisKey},
 * {@code deleteByEncodedRedisKey}, {@link #flush()}) must call the method it overrides: the client relies on it to forget the
 * reads that are in flight for the requests concerned.
 * <p>
 * This class is thread-safe. One lock guards the entries, the index and the calls to the policy, to
 * {@link #buildEntry(CacheKey)}, to {@link Entry#store(byte[])} and to {@link Entry#remove()}. The lock is not available to a
 * subclass: what an override does before or after it calls the method it overrides runs under the lock only if this class made
 * the call.
 *
 * @param <K> Key type.
 * @since 8.0
 * @see CacheFactory
 */
public abstract class AbstractCache<K> implements Cache<K> {

    private final Object lock = new Object();

    // every request this cache knows: the ones a reply is stored for and the ones that are being read. Guarded by lock.
    private final Map<CacheKey, Entry> entries = new HashMap<>();

    // guarded by lock
    private final Map<ByteBuffer, Set<CacheKey>> redisKeyIndex = new HashMap<>();

    private final CacheStatistics statistics = new CacheStatistics();

    private final RedisCodec<K, ?> codec;

    private final int maxSize;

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
     */
    protected AbstractCache(RedisCodec<K, ?> codec, int maxSize, Function<Cache<?>, EvictionPolicy> evictionPolicySupplier) {

        LettuceAssert.notNull(codec, "RedisCodec must not be null");
        LettuceAssert.notNull(evictionPolicySupplier, "EvictionPolicy function must not be null");

        this.codec = codec;
        this.maxSize = maxSize;
        this.evictionPolicy = evictionPolicySupplier.apply(this);

        LettuceAssert.notNull(this.evictionPolicy, "EvictionPolicy must not be null");
    }

    @Override
    public CacheEntry get(CacheKey key) {

        LettuceAssert.notNull(key, "CacheKey must not be null");

        synchronized (lock) {

            Entry entry = entries.get(key);

            if (entry == null || !entry.isValid()) {

                if (entry != null && !entry.getKey().isReserved()) {
                    // the reply left without this cache dropping it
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

            Entry entry = entry(key);

            entry.store(reply);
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

            CacheEntry entry = entries.get(key);

            return entry != null && entry.isValid();
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * A single reply that leaves this cache passes this method: an invalidation and an eviction call it for each request they
     * drop, while this cache holds its lock. It has the entry drop the reply through {@link Entry#remove()}. {@link #flush()}
     * does not call it.
     */
    @Override
    public CacheEntry delete(CacheKey key) {

        LettuceAssert.notNull(key, "CacheKey must not be null");

        synchronized (lock) {

            Entry entry = entries.get(key);

            if (entry == null) {
                return null;
            }

            boolean stored = entry.isValid();

            // under the lock: the entry stops being valid here and now
            entry.remove();
            forget(key);
            evictionPolicy.reset(key);

            return stored ? entry : null;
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
                deleted |= delete(key) != null;
            }

            return deleted;
        }
    }

    @Override
    public boolean deleteByRedisKey(K key) {

        LettuceAssert.notNull(key, "Key must not be null");

        return deleteByEncodedRedisKey(codec.encodeKey(key));
    }

    /**
     * {@inheritDoc}
     * <p>
     * This class forgets every request at once. It does not call {@link #delete(CacheKey)} for them and does not call
     * {@link Entry#remove()} for their entries. A subclass whose entries keep their replies elsewhere overrides this method to
     * drop every reply it keeps, and calls this method first.
     */
    @Override
    public int flush() {

        synchronized (lock) {

            int flushed = getSize();

            for (CacheEntry entry : entries.values()) {
                entry.getKey().releaseAll();
            }

            entries.clear();
            redisKeyIndex.clear();
            evictionPolicy.resetAll();

            return flushed;
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * This class does not count the replies. It calls this method with and without its lock, and so does an application, from
     * any thread.
     */
    @Override
    public abstract int getSize();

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
     * Build the entry of a request. This cache calls it while it holds its lock when it first learns of a request, either
     * because a reply is stored for it or because it is being read, and keeps the entry for as long as it knows the request.
     * <p>
     * The entry this class builds keeps the reply of its request itself. A subclass overrides this method to build entries of
     * its own.
     *
     * @param key the request key, never {@code null}.
     * @return the entry of the request, must not be {@code null}. It must be created with {@code key}.
     */
    protected Entry buildEntry(CacheKey key) {
        return new Entry(key);
    }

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

            Entry entry = entries.get(key);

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
                // not kept: evicted right away, or refused by the entry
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

            Entry entry = entries.get(key);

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
    private Entry entry(CacheKey key) {

        Entry entry = entries.get(key);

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

            // an eviction only if a reply was stored: the policy may still track a request whose reply left on its own
            if (delete(evicted) != null) {
                statistics.eviction();
            }
        }
    }

    /**
     * Remove the entry of a request and its index records. Must be called under the lock.
     */
    private void forget(CacheKey key) {

        Entry removed = entries.remove(key);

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

    /**
     * The {@link CacheEntry} of an {@link AbstractCache}: what the cache knows of one request. An entry of this class keeps the
     * reply of its request itself. A subclass keeps the reply elsewhere by overriding {@link #getReply()},
     * {@link #store(byte[])} and {@link #remove()}.
     * <p>
     * While the request is being read and no reply is stored yet, the entry is not valid.
     * <p>
     * The cache calls {@link #store(byte[])} and {@link #remove()} while it holds its lock. {@link #getReply()} and
     * {@link #isValid()} are called from any thread, with and without that lock.
     *
     * @since 8.0
     */
    protected static class Entry implements CacheEntry {

        private final CacheKey key;

        private volatile byte[] reply;

        /**
         * Create a new entry.
         *
         * @param key the request key, must not be {@code null}.
         */
        protected Entry(CacheKey key) {

            LettuceAssert.notNull(key, "CacheKey must not be null");

            this.key = key;
        }

        @Override
        public final CacheKey getKey() {
            return key;
        }

        @Override
        public byte[] getReply() {
            return reply;
        }

        /**
         * {@inheritDoc}
         * <p>
         * An entry of this class is valid if {@link #getReply()} returns a reply.
         */
        @Override
        public boolean isValid() {
            return getReply() != null;
        }

        /**
         * Keep the reply of the request, replacing one already kept for it. The cache calls it from
         * {@link AbstractCache#set(CacheKey, byte[])} while it holds its lock. Afterwards {@link #isValid()} tells the cache
         * whether the reply was kept.
         *
         * @param reply the raw reply bytes, never {@code null}. The array must not be changed.
         */
        protected void store(byte[] reply) {
            this.reply = reply;
        }

        /**
         * Drop the reply kept for the request. The cache calls it from {@link AbstractCache#delete(CacheKey)} while it holds
         * its lock, also if no reply is kept. Afterwards {@link #isValid()} must return {@code false}.
         */
        protected void remove() {
            this.reply = null;
        }

    }

}
