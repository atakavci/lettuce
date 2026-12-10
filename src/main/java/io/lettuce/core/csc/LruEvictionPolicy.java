/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.util.Iterator;
import java.util.LinkedHashMap;

/**
 * Least-recently-used {@link EvictionPolicy}: once it tracks more entries than the maximum of its cache, the least recently
 * used one is due. Not thread-safe; the owning {@link Cache} calls it under its lock.
 */
class LruEvictionPolicy implements EvictionPolicy {

    private final LinkedHashMap<CacheKey, Boolean> order = new LinkedHashMap<>(16, 0.75f, true);

    private final Cache<?> cache;

    LruEvictionPolicy(Cache<?> cache) {
        this.cache = cache;
    }

    @Override
    public EvictionType getType() {
        return EvictionType.AGE;
    }

    @Override
    public String getName() {
        return "LRU";
    }

    @Override
    public void touch(CacheKey key) {
        // moves a known key to the most recently used end
        order.put(key, Boolean.TRUE);
    }

    @Override
    public CacheKey evictNext() {

        if (order.size() <= cache.getMaxSize()) {
            return null;
        }

        Iterator<CacheKey> iterator = order.keySet().iterator();
        CacheKey eldest = iterator.next();
        iterator.remove();
        return eldest;
    }

    @Override
    public boolean reset(CacheKey key) {
        return order.remove(key) != null;
    }

    @Override
    public int resetAll() {
        int tracked = order.size();
        order.clear();
        return tracked;
    }

}
