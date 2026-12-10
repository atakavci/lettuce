/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core;

import static io.lettuce.TestTags.UNIT_TEST;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.csc.AbstractCache;
import io.lettuce.core.csc.Cache;
import io.lettuce.core.csc.CacheEntry;
import io.lettuce.core.csc.CacheFactory;
import io.lettuce.core.csc.CacheKey;
import io.lettuce.core.csc.CacheStorage;
import io.lettuce.core.csc.ClientSideCachingOptions;

/**
 * Unit tests for the two ways an application can supply its own cache, written from outside the {@code csc} package as an
 * application would: a {@link CacheStorage} under the built-in cache, and a subclass of {@link AbstractCache}.
 */
@Tag(UNIT_TEST)
class ClientSideCachingExtensionUnitTests {

    @Test
    void storageOfTheApplicationIsUsedByTheBuiltInCache() {

        ClientSideCachingOptions options = ClientSideCachingOptions.builder().enabled(true).maxEntries(7)
                .cacheFactory(CacheFactory.builtin(ApplicationStorage::new)).build();

        Cache<String> cache = options.getCacheFactory().create(options, StringCodec.UTF8);

        assertThat(cache).isNotInstanceOf(ApplicationCache.class);
        assertThat(cache.getMaxSize()).isEqualTo(7);
        assertThat(cache.getEvictionPolicy().getName()).isEqualTo("LRU");
        assertThat(cache.getSize()).isZero();

        assertThat(cache.flush()).isZero();

        assertThat(ApplicationStorage.cleared.get()).isEqualTo(1);
    }

    @Test
    void cacheOfTheApplicationIsCreatedByItsFactory() {

        CacheFactory factory = new CacheFactory() {

            @Override
            public <K> AbstractCache<K> create(ClientSideCachingOptions options, RedisCodec<K, ?> codec) {
                return new ApplicationCache<>(codec, options);
            }

        };

        ClientSideCachingOptions options = ClientSideCachingOptions.builder().enabled(true).maxEntries(7).cacheFactory(factory)
                .build();

        Cache<String> cache = options.getCacheFactory().create(options, StringCodec.UTF8);

        assertThat(cache).isInstanceOf(ApplicationCache.class);
        assertThat(cache.getMaxSize()).isEqualTo(7);
        assertThat(cache.getEvictionPolicy().getName()).isEqualTo("LRU");

        assertThat(cache.deleteByRedisKey("key")).isFalse();
        assertThat(cache.flush()).isZero();

        assertThat(((ApplicationCache<String>) cache).flushed).isEqualTo(1);
    }

    /**
     * A storage as an application would write it.
     */
    static class ApplicationStorage implements CacheStorage {

        static final AtomicInteger cleared = new AtomicInteger();

        // read by the entries without the lock of the cache
        final Map<CacheKey, byte[]> replies = new ConcurrentHashMap<>();

        @Override
        public byte[] get(CacheKey key) {
            return replies.get(key);
        }

        @Override
        public void put(CacheKey key, byte[] reply) {
            replies.put(key, reply);
        }

        @Override
        public boolean remove(CacheKey key) {
            return replies.remove(key) != null;
        }

        @Override
        public void clear() {
            cleared.incrementAndGet();
            replies.clear();
        }

        @Override
        public int size() {
            return replies.size();
        }

    }

    /**
     * A cache as an application would write it: it extends the base class, keeps its replies in a storage of its own, builds
     * its own entries and counts the flushes.
     */
    static class ApplicationCache<K> extends AbstractCache<K> {

        private final ApplicationStorage storage;

        int flushed;

        ApplicationCache(RedisCodec<K, ?> codec, ClientSideCachingOptions options) {
            this(codec, options, new ApplicationStorage());
        }

        private ApplicationCache(RedisCodec<K, ?> codec, ClientSideCachingOptions options, ApplicationStorage storage) {

            super(codec, options.getMaxEntries(), options.getEvictionPolicySupplier(), storage);

            this.storage = storage;
        }

        @Override
        protected CacheEntry buildEntry(CacheKey key) {

            return new CacheEntry() {

                @Override
                public CacheKey getKey() {
                    return key;
                }

                @Override
                public byte[] getReply() {
                    return storage.get(key);
                }

                @Override
                public boolean isValid() {
                    return storage.get(key) != null;
                }

            };
        }

        @Override
        public int flush() {

            flushed++;
            return super.flush();
        }

    }

}
