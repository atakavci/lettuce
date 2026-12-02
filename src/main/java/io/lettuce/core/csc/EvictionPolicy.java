/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.util.function.Supplier;

/**
 * Picks the entry to drop when a {@link ClientSideCache} is full. Each store gets its own instance. All callbacks run inline
 * while the store holds its lock, so an implementation needs no synchronization of its own, must be fast and must not call back
 * into the cache.
 *
 * @since 8.0
 */
public interface EvictionPolicy {

    /**
     * Return the name of this policy, used for statistics and logging.
     *
     * @return the policy name.
     */
    String name();

    /**
     * Record that an entry was stored.
     *
     * @param key the entry key.
     * @param payloadBytes size of the stored reply in bytes.
     */
    void onInsert(CacheKey key, int payloadBytes);

    /**
     * Record that an entry was hit.
     *
     * @param key the entry key.
     */
    void onAccess(CacheKey key);

    /**
     * Record that an entry left the store.
     *
     * @param key the entry key.
     */
    void onRemove(CacheKey key);

    /**
     * Record that the store was flushed.
     */
    void onClear();

    /**
     * Select the entry to drop when the store is full.
     *
     * @return the key of the entry to drop, or {@code null} if the policy cannot name one.
     */
    CacheKey selectVictim();

    /**
     * Return the default policy: least recently used first.
     *
     * @return a supplier creating a new LRU policy per store.
     */
    static Supplier<EvictionPolicy> lru() {
        return LruEvictionPolicy::new;
    }

}
