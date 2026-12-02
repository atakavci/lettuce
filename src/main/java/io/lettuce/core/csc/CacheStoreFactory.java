/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.internal.LettuceAssert;

public final class CacheStoreFactory {

    private CacheStoreFactory() {
    }

    public static <K, V> CacheStore<K, V> create(ClientSideCachingOptions options, RedisCodec<K, V> codec) {

        LettuceAssert.notNull(options, "ClientSideCachingOptions must not be null");
        LettuceAssert.notNull(codec, "RedisCodec must not be null");

        EvictionPolicy evictionPolicy = options.getEvictionPolicy().get();
        LettuceAssert.notNull(evictionPolicy, "EvictionPolicy must not be null");

        return new CacheStoreImpl<>(codec, options.getMaxEntries(), evictionPolicy);
    }

}
