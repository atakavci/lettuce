/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.util.concurrent.atomic.LongAdder;

/**
 * Counters of one {@link ClientSideCache}.
 *
 * @since 8.0
 */
public class CacheStatistics {

    private final LongAdder hits = new LongAdder();

    private final LongAdder misses = new LongAdder();

    private final LongAdder evictions = new LongAdder();

    private final LongAdder evictionFailures = new LongAdder();

    private final LongAdder redundantFills = new LongAdder();

    private final LongAdder refusedPrefixes = new LongAdder();

    CacheStatistics() {
    }

    /**
     * @return the number of lookups answered from the store.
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
     * @return the number of entries dropped by the eviction policy to make room.
     */
    public long getEvictions() {
        return evictions.sum();
    }

    /**
     * @return the number of replies not stored because the eviction policy named no valid victim.
     */
    public long getEvictionFailures() {
        return evictionFailures.sum();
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

    void hit() {
        hits.increment();
    }

    void miss() {
        misses.increment();
    }

    void eviction() {
        evictions.increment();
    }

    void evictionFailure() {
        evictionFailures.increment();
    }

    void redundantFill() {
        redundantFills.increment();
    }

    void refusedPrefix() {
        refusedPrefixes.increment();
    }

    @Override
    public String toString() {
        return "CacheStatistics [hits=" + getHits() + ", misses=" + getMisses() + ", evictions=" + getEvictions()
                + ", evictionFailures=" + getEvictionFailures() + ", redundantFills=" + getRedundantFills()
                + ", refusedPrefixes=" + getRefusedPrefixes() + "]";
    }

}
