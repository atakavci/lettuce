/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.util.function.Function;

import io.lettuce.core.codec.RedisCodec;

/**
 * The built-in {@link Cache}: {@link AbstractCache} with entries that hold no reply and ask the {@link CacheStorage} of the
 * cache each time they are asked.
 * <p>
 * This class is part of the internal API.
 *
 * @param <K> Key type.
 * @since 8.0
 */
final class CacheImpl<K> extends AbstractCache<K> {

    private final CacheStorage storage;

    /**
     * Create a new cache.
     *
     * @param codec the codec of the connection.
     * @param maxSize the maximum number of stored replies; the eviction policy reads it from this cache and enforces it.
     * @param evictionPolicySupplier the function creating the eviction policy of this cache.
     * @param storage where this cache keeps its replies.
     */
    CacheImpl(RedisCodec<K, ?> codec, int maxSize, Function<Cache<?>, EvictionPolicy> evictionPolicySupplier,
            CacheStorage storage) {

        super(codec, maxSize, evictionPolicySupplier, storage);

        this.storage = storage;
    }

    @Override
    protected CacheEntry buildEntry(CacheKey key) {
        return new CacheEntryImpl(key, storage);
    }

}
