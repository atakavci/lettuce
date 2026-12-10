/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.util.concurrent.atomic.LongAdder;

/**
 * Counters of one {@link Cache}. The application reads them. The cache that owns them counts hits, misses and evictions; the
 * client counts redundant fills and refused prefixes.
 *
 * @since 8.0
 */
public class CacheStatistics {

    private final LongAdder hits = new LongAdder();

    private final LongAdder misses = new LongAdder();

    private final LongAdder evictions = new LongAdder();

    private final LongAdder redundantFills = new LongAdder();

    private final LongAdder refusedPrefixes = new LongAdder();

    /**
     * Create counters that start at zero.
     */
    CacheStatistics() {
    }

    /**
     * @return the number of lookups answered from the cache.
     */
    public long getHits() {
        return hits.sum();
    }

    /**
     * @return the number of lookups that found no stored reply.
     */
    public long getMisses() {
        return misses.sum();
    }

    /**
     * @return the number of entries dropped by the eviction policy.
     */
    public long getEvictions() {
        return evictions.sum();
    }

    /**
     * @return the number of replies not stored because a concurrent read had stored the same request already.
     */
    public long getRedundantFills() {
        return redundantFills.sum();
    }

    /**
     * @return the number of {@code CLIENT CACHING} prefixes the server refused.
     */
    public long getRefusedPrefixes() {
        return refusedPrefixes.sum();
    }

    /**
     * Count a lookup answered from the cache. Called by the {@link Cache} that owns these counters.
     */
    public void hit() {
        hits.increment();
    }

    /**
     * Count a lookup that found no stored reply. Called by the {@link Cache} that owns these counters.
     */
    public void miss() {
        misses.increment();
    }

    /**
     * Count an entry dropped by the eviction policy. Called by the {@link Cache} that owns these counters.
     */
    public void eviction() {
        evictions.increment();
    }

    /**
     * Count a reply not stored because a concurrent read had stored the same request already. Called by the client.
     */
    public void redundantFill() {
        redundantFills.increment();
    }

    /**
     * Count a {@code CLIENT CACHING} prefix the server refused. Called by the client.
     */
    public void refusedPrefix() {
        refusedPrefixes.increment();
    }

    @Override
    public String toString() {
        return "CacheStatistics [hits=" + getHits() + ", misses=" + getMisses() + ", evictions=" + getEvictions()
                + ", redundantFills=" + getRedundantFills() + ", refusedPrefixes=" + getRefusedPrefixes() + "]";
    }

}
