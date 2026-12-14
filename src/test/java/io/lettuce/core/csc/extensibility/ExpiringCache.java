/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc.extensibility;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;

import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.csc.AbstractCache;
import io.lettuce.core.csc.Cache;
import io.lettuce.core.csc.CacheFactory;
import io.lettuce.core.csc.CacheKey;
import io.lettuce.core.csc.CacheStorage;
import io.lettuce.core.csc.ClientSideCachingOptions;
import io.lettuce.core.csc.EvictionPolicy;

/**
 * Example of a client-side cache an application supplies, written against the public API of {@code io.lettuce.core.csc} only.
 * The cache itself is the built-in one. The example uses the three places the client lets an application in without writing a
 * cache:
 * <ul>
 * <li>a {@link CacheFactory}, which creates the parts below for each connection and hands them to the built-in cache through
 * {@link CacheFactory#builtin(java.util.function.Supplier)};</li>
 * <li>a {@link CacheStorage} that keeps the replies, lets them expire after a time to live, does not keep a reply above a size
 * limit, counts the bytes and tells a listener about every reply that leaves;</li>
 * <li>an {@link EvictionPolicy} that evicts the oldest reply first, once the cache holds more replies than
 * {@link Cache#getMaxSize()} or more bytes than its limit.</li>
 * </ul>
 * An instance of this class is what the application holds of one such cache: the cache of the connection and its storage.
 * Usage:
 *
 * <pre class="code">
 * 
 * ExpiringCache.Factory factory = ExpiringCache.factory(new ExpiringCache.Settings().timeToLiveMillis(30_000));
 * ClientSideCachingOptions caching = ClientSideCachingOptions.builder().enabled(true).maxEntries(10_000).cacheFactory(factory)
 *         .build();
 * // ... and later, from time to time
 * factory.of(connection.getClientSideCache()).expire();
 * </pre>
 */
public class ExpiringCache {

    private final Cache<?> cache;

    private final Storage storage;

    private ExpiringCache(Cache<?> cache, Storage storage) {
        this.cache = cache;
        this.storage = storage;
    }

    /**
     * Create the factory to configure through {@link ClientSideCachingOptions.Builder#cacheFactory(CacheFactory)}.
     *
     * @param settings the settings of every cache the factory creates.
     * @return the factory.
     */
    public static Factory factory(Settings settings) {
        return new Factory(settings);
    }

    /**
     * Drop the replies that are past their time to live and were not read since. To be called by the application from time to
     * time; the cache has no thread of its own.
     *
     * @return the number of replies dropped.
     */
    public int expire() {

        List<CacheKey> expired = storage.expiredKeys();

        for (CacheKey key : expired) {
            // through the cache, so that it forgets the request as well
            cache.delete(key);
        }

        return expired.size();
    }

    /**
     * @return the bytes of the replies kept.
     */
    public long getBytes() {
        return storage.bytes();
    }

    /**
     * @return the number of replies not kept because they were above the size limit.
     */
    public long getRefused() {
        return storage.refused.sum();
    }

    /**
     * @return the number of replies dropped because they were past their time to live.
     */
    public long getExpired() {
        return storage.expired.sum();
    }

    /**
     * Creates the cache of a connection: the built-in cache on a {@link Storage} and an {@link OldestFirstPolicy} of its own.
     * The factory is the only place where the two can be given to each other.
     */
    public static class Factory implements CacheFactory {

        private final Settings settings;

        // a storage does not refer to its cache, so a cache that is no longer used is not kept here
        private final Map<Cache<?>, Storage> storages = Collections.synchronizedMap(new WeakHashMap<>());

        Factory(Settings settings) {
            this.settings = settings;
        }

        @Override
        public <K> AbstractCache<K> create(ClientSideCachingOptions options, RedisCodec<K, ?> codec) {

            // one storage for each cache
            Storage storage = new Storage(settings);

            // the built-in cache reads its maximum and its policy from the options: the policy of the client is replaced
            ClientSideCachingOptions builtin = ClientSideCachingOptions.builder().maxEntries(options.getMaxEntries())
                    .evictionPolicySupplier(cache -> new OldestFirstPolicy(cache, storage, settings.maxBytes)).build();

            AbstractCache<K> cache = CacheFactory.builtin(() -> storage).create(builtin, codec);

            storages.put(cache, storage);

            return cache;
        }

        /**
         * Return what this factory knows of a cache it created.
         *
         * @param cache the cache of a connection, as {@code getClientSideCache()} returns it.
         * @return the cache with its storage.
         * @throws IllegalArgumentException if this factory did not create {@code cache}.
         */
        public ExpiringCache of(Cache<?> cache) {

            Storage storage = storages.get(cache);

            if (storage == null) {
                throw new IllegalArgumentException("Not a cache of this factory");
            }

            return new ExpiringCache(cache, storage);
        }

    }

    /**
     * Settings of an {@link ExpiringCache}.
     */
    public static class Settings {

        long timeToLiveMillis = 60_000;

        long maxBytes = Long.MAX_VALUE;

        int maxReplyBytes = Integer.MAX_VALUE;

        LongSupplier clock = System::currentTimeMillis;

        RemovalListener removalListener = (key, replyBytes) -> {
        };

        public Settings timeToLiveMillis(long timeToLiveMillis) {
            this.timeToLiveMillis = timeToLiveMillis;
            return this;
        }

        public Settings maxBytes(long maxBytes) {
            this.maxBytes = maxBytes;
            return this;
        }

        public Settings maxReplyBytes(int maxReplyBytes) {
            this.maxReplyBytes = maxReplyBytes;
            return this;
        }

        public Settings clock(LongSupplier clock) {
            this.clock = clock;
            return this;
        }

        public Settings removalListener(RemovalListener removalListener) {
            this.removalListener = removalListener;
            return this;
        }

    }

    /**
     * Told about every reply that leaves the cache, whatever the reason. Called while the cache holds its lock, or on the
     * thread of a lookup: it must be fast and must not call the cache.
     */
    public interface RemovalListener {

        void onRemoval(CacheKey key, int replyBytes);

    }

    /**
     * Keeps the replies with the time they expire at. The cache calls it with and without its lock, so the map is a concurrent
     * one and the bytes are counted atomically.
     */
    static class Storage implements CacheStorage {

        private final Map<CacheKey, Slot> slots = new ConcurrentHashMap<>();

        private final AtomicLong bytes = new AtomicLong();

        private final LongAdder expired = new LongAdder();

        private final LongAdder refused = new LongAdder();

        private final long timeToLiveMillis;

        private final int maxReplyBytes;

        private final LongSupplier clock;

        private final RemovalListener removalListener;

        Storage(Settings settings) {
            this.timeToLiveMillis = settings.timeToLiveMillis;
            this.maxReplyBytes = settings.maxReplyBytes;
            this.clock = settings.clock;
            this.removalListener = settings.removalListener;
        }

        @Override
        public byte[] get(CacheKey key) {

            Slot slot = slots.get(key);

            if (slot == null) {
                return null;
            }

            if (slot.isExpired(clock.getAsLong())) {

                // dropped here and now: a reply that was only hidden would stay in this storage for good once the cache forgot
                // the request
                if (drop(key, slot)) {
                    expired.increment();
                }
                return null;
            }

            return slot.reply;
        }

        @Override
        public void put(CacheKey key, byte[] reply) {

            if (reply.length > maxReplyBytes) {

                refused.increment();

                // an older reply of the request must not outlive the one that is not kept; the entry of the request is not
                // valid then, which tells the cache that the reply was not kept
                remove(key);
                return;
            }

            Slot previous = slots.put(key, new Slot(reply, clock.getAsLong() + timeToLiveMillis));

            bytes.addAndGet(reply.length - (previous == null ? 0 : previous.reply.length));
        }

        @Override
        public boolean remove(CacheKey key) {

            Slot slot = slots.get(key);

            return slot != null && drop(key, slot);
        }

        @Override
        public void clear() {

            // one by one, so that the bytes stay right while a lookup drops an expired reply
            for (Map.Entry<CacheKey, Slot> entry : slots.entrySet()) {
                drop(entry.getKey(), entry.getValue());
            }
        }

        @Override
        public int size() {
            // counts the replies that are past their time to live and were not asked for since
            return slots.size();
        }

        long bytes() {
            return bytes.get();
        }

        boolean holds(CacheKey key) {
            return slots.containsKey(key);
        }

        List<CacheKey> expiredKeys() {

            long now = clock.getAsLong();
            List<CacheKey> keys = new ArrayList<>();

            for (Map.Entry<CacheKey, Slot> entry : slots.entrySet()) {
                if (entry.getValue().isExpired(now)) {
                    keys.add(entry.getKey());
                }
            }

            return keys;
        }

        private boolean drop(CacheKey key, Slot slot) {

            if (!slots.remove(key, slot)) {
                return false;
            }

            bytes.addAndGet(-slot.reply.length);
            removalListener.onRemoval(key, slot.reply.length);
            return true;
        }

    }

    static class Slot {

        final byte[] reply;

        final long expiresAt;

        Slot(byte[] reply, long expiresAt) {
            this.reply = reply;
            this.expiresAt = expiresAt;
        }

        boolean isExpired(long now) {
            return now >= expiresAt;
        }

    }

    /**
     * Evicts the reply that was stored first. A policy is told keys only, so it reads the bytes from the storage it was given.
     * The cache calls it under its lock: no synchronization here.
     */
    static class OldestFirstPolicy implements EvictionPolicy {

        private final Set<CacheKey> order = new LinkedHashSet<>();

        private final Cache<?> cache;

        private final Storage storage;

        private final long maxBytes;

        OldestFirstPolicy(Cache<?> cache, Storage storage, long maxBytes) {
            // the cache is still being constructed: kept, not called
            this.cache = cache;
            this.storage = storage;
            this.maxBytes = maxBytes;
        }

        @Override
        public EvictionType getType() {
            return EvictionType.MISC;
        }

        @Override
        public String getName() {
            return "OLDEST_FIRST";
        }

        @Override
        public void touch(CacheKey key) {

            // the cache also tells about a reply the storage did not keep
            if (storage.holds(key)) {
                // a key that is known keeps its place: a hit does not make a reply younger
                order.add(key);
            }
        }

        @Override
        public CacheKey evictNext() {

            if (order.isEmpty() || (order.size() <= cache.getMaxSize() && storage.bytes() <= maxBytes)) {
                return null;
            }

            Iterator<CacheKey> iterator = order.iterator();
            CacheKey oldest = iterator.next();
            iterator.remove();
            return oldest;
        }

        @Override
        public boolean reset(CacheKey key) {
            return order.remove(key);
        }

        @Override
        public int resetAll() {

            int tracked = order.size();
            order.clear();
            return tracked;
        }

    }

}
