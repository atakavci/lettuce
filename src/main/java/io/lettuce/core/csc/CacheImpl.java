/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.util.function.Function;

import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.internal.LettuceAssert;

/**
 * The built-in {@link Cache}: {@link AbstractCache} with the replies in a {@link CacheStorage} and entries that hold no reply
 * and ask that storage each time they are asked.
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
     * @param storage where this cache keeps its replies, must not be {@code null}.
     */
    CacheImpl(RedisCodec<K, ?> codec, int maxSize, Function<Cache<?>, EvictionPolicy> evictionPolicySupplier,
            CacheStorage storage) {

        super(codec, maxSize, evictionPolicySupplier);

        LettuceAssert.notNull(storage, "CacheStorage must not be null");

        this.storage = storage;
    }

    @Override
    public int flush() {

        // the base class first: once it forgot the requests, no lookup finds their replies. A read that is dispatched before
        // the storage is cleared can still build an entry on a reply from before the flush, as if it had come just before it.
        int flushed = super.flush();

        storage.clear();

        return flushed;
    }

    @Override
    public int getSize() {
        return storage.size();
    }

    @Override
    protected Entry buildEntry(CacheKey key) {
        return new CacheEntryImpl(key, storage);
    }

}
