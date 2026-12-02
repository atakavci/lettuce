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
 * Least-recently-used {@link EvictionPolicy}. Not thread-safe; the owning {@link ClientSideCache} calls it under its lock.
 */
class LruEvictionPolicy implements EvictionPolicy {

    private final LinkedHashMap<CacheKey, Boolean> order = new LinkedHashMap<>(16, 0.75f, true);

    @Override
    public String name() {
        return "LRU";
    }

    @Override
    public void onInsert(CacheKey key, int payloadBytes) {
        order.put(key, Boolean.TRUE);
    }

    @Override
    public void onAccess(CacheKey key) {
        order.get(key);
    }

    @Override
    public void onRemove(CacheKey key) {
        order.remove(key);
    }

    @Override
    public void onClear() {
        order.clear();
    }

    @Override
    public CacheKey selectVictim() {

        Iterator<CacheKey> iterator = order.keySet().iterator();
        return iterator.hasNext() ? iterator.next() : null;
    }

}
