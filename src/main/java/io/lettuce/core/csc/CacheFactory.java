/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.util.function.Supplier;

import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.internal.LettuceAssert;

/**
 * Creates the {@link Cache} of a connection with client-side caching. It is set through
 * {@link ClientSideCachingOptions.Builder#cacheFactory(CacheFactory)}.
 * <p>
 * An application can change the cache at two levels:
 * <ul>
 * <li>Replace only where the built-in cache keeps its replies, with {@link #builtin(Supplier)} and a {@link CacheStorage}. A
 * factory of its own can call {@link #builtin(Supplier)} to hand the built-in cache a storage it created.</li>
 * <li>Replace the cache, with a factory of its own that returns a subclass of {@link AbstractCache}. Such a cache keeps its
 * replies itself.</li>
 * </ul>
 *
 * @since 8.0
 */
public interface CacheFactory {

    /**
     * Create the cache of one connection. Called once per connection, before the connection is established. The connection owns
     * the cache it gets; sharing one cache between connections is not supported.
     *
     * @param options the caching options of the client, never {@code null}. A cache of the application decides whether it
     *        applies {@link ClientSideCachingOptions#getMaxEntries()} and
     *        {@link ClientSideCachingOptions#getEvictionPolicySupplier()}.
     * @param codec the codec of the connection, never {@code null}. It encodes the keys of
     *        {@link Cache#deleteByRedisKey(Object)}.
     * @param <K> Key type.
     * @return the new and still empty cache, must not be {@code null}.
     */
    <K> AbstractCache<K> create(ClientSideCachingOptions options, RedisCodec<K, ?> codec);

    /**
     * Return the default factory. It creates the built-in cache, which keeps its replies on the heap and applies the maximum
     * number of entries and the eviction policy of the options.
     *
     * @return the factory of the built-in cache.
     */
    static CacheFactory builtin() {
        return builtin(MapCacheStorage::new);
    }

    /**
     * Return a factory for the built-in cache that keeps its replies in the given kind of storage.
     *
     * @param storage called once per cache for the storage of that cache, must not be {@code null}. It must return a new
     *        storage each time and must not return {@code null}.
     * @return the factory of the built-in cache on that storage.
     */
    static CacheFactory builtin(Supplier<CacheStorage> storage) {

        LettuceAssert.notNull(storage, "CacheStorage supplier must not be null");

        return new CacheFactory() {

            @Override
            public <K> AbstractCache<K> create(ClientSideCachingOptions options, RedisCodec<K, ?> codec) {
                return new CacheImpl<>(codec, options.getMaxEntries(), options.getEvictionPolicySupplier(), storage.get());
            }

        };
    }

}
