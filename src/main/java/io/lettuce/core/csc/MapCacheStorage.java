/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The default {@link CacheStorage}: replies on the heap, in a map.
 */
class MapCacheStorage implements CacheStorage {

    private final Map<CacheKey, byte[]> replies = new ConcurrentHashMap<>();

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
        replies.clear();
    }

    @Override
    public int size() {
        return replies.size();
    }

}
