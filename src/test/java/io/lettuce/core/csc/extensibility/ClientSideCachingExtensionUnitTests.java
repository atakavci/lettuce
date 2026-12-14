/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc.extensibility;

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

        AtomicInteger created = new AtomicInteger();
        AtomicInteger cleared = new AtomicInteger();

        // a factory of the application that hands its storage to the built-in cache
        CacheFactory factory = new CacheFactory() {

            @Override
            public <K> AbstractCache<K> create(ClientSideCachingOptions options, RedisCodec<K, ?> codec) {

                return CacheFactory.builtin(() -> {
                    created.incrementAndGet();
                    return new ApplicationStorage(cleared);
                }).create(options, codec);
            }

        };

        ClientSideCachingOptions options = ClientSideCachingOptions.builder().enabled(true).maxEntries(7).cacheFactory(factory)
                .build();

        Cache<String> cache = options.getCacheFactory().create(options, StringCodec.UTF8);

        assertThat(cache).isNotInstanceOf(ApplicationCache.class);
        assertThat(cache.getMaxSize()).isEqualTo(7);
        assertThat(cache.getEvictionPolicy().getName()).isEqualTo("LRU");
        assertThat(cache.getSize()).isZero();
        assertThat(cache.flush()).isZero();

        assertThat(created.get()).isEqualTo(1);
        assertThat(cleared.get()).isEqualTo(1);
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

        // called with and without the lock of the cache
        final Map<CacheKey, byte[]> replies = new ConcurrentHashMap<>();

        private final AtomicInteger cleared;

        ApplicationStorage(AtomicInteger cleared) {
            this.cleared = cleared;
        }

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
     * A cache as an application would write it: it extends the base class and has no storage. The entries of the base class
     * keep the replies; the entries built here only count them. It also counts the flushes.
     */
    static class ApplicationCache<K> extends AbstractCache<K> {

        // read with and without the lock of the cache
        private final AtomicInteger size = new AtomicInteger();

        int flushed;

        ApplicationCache(RedisCodec<K, ?> codec, ClientSideCachingOptions options) {
            super(codec, options.getMaxEntries(), options.getEvictionPolicySupplier());
        }

        @Override
        public int getSize() {
            return size.get();
        }

        @Override
        protected Entry buildEntry(CacheKey key) {

            return new Entry(key) {

                @Override
                protected void store(byte[] reply) {

                    if (!isValid()) {
                        size.incrementAndGet();
                    }

                    super.store(reply);
                }

                @Override
                protected void remove() {

                    if (isValid()) {
                        size.decrementAndGet();
                    }

                    super.remove();
                }

            };
        }

        @Override
        public int flush() {

            flushed++;

            int dropped = super.flush();

            // the entries are gone with their replies
            size.set(0);

            return dropped;
        }

    }

}
