/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import io.lettuce.core.internal.LettuceAssert;

/**
 * Decides when an entry of a {@link Cache} is evicted, and which one. The cache does not limit its own size: after every stored
 * reply it asks the policy through {@link #evictNext()} and drops the entries the policy returns.
 * <p>
 * One policy instance belongs to exactly one cache. The cache is created first and the policy is created for it, so a policy
 * can keep its cache and read from it, for example {@link Cache#getMaxSize()} and {@link Cache#getSize()}.
 * <p>
 * A policy keeps the eviction metadata of the stored entries only; the cache keeps the entries. The policy learns about an
 * entry through {@link #touch(CacheKey)} and stops tracking it in {@link #evictNext()}, {@link #reset(CacheKey)} or
 * {@link #resetAll()}.
 * <p>
 * The built-in cache calls all methods inline while it holds its lock, so an implementation needs no synchronization of its
 * own, must be fast and must not change the cache from inside a call.
 *
 * @since 8.0
 */
public interface EvictionPolicy {

    /**
     * Return the kind of this policy.
     *
     * @return the policy type.
     */
    EvictionType getType();

    /**
     * Return the name of this policy, used for statistics and logging.
     *
     * @return the policy name.
     */
    String getName();

    /**
     * Update the eviction metadata of an entry. Called when the entry is stored and on every hit.
     *
     * @param key the entry key.
     */
    void touch(CacheKey key);

    /**
     * Evict the next entry that is due: stop tracking it and return its key. The cache calls this method after every stored
     * reply, repeatedly, until it returns {@code null}, and drops the entry of each returned key. It calls
     * {@link #reset(CacheKey)} for a returned key as for any other entry it drops; the policy no longer tracks the key then.
     *
     * @return the key of the evicted entry, or {@code null} if no entry is due.
     */
    CacheKey evictNext();

    /**
     * Evict up to {@code n} entries that are due. The cache evicts through {@link #evictNext()} and does not call this method.
     *
     * @param n the maximum number of entries to evict, must not be negative.
     * @return the keys of the evicted entries in eviction order; fewer than {@code n} if fewer entries are due.
     */
    default List<CacheKey> evictMany(int n) {

        LettuceAssert.isTrue(n >= 0, "Number of entries to evict must not be negative");

        List<CacheKey> evicted = new ArrayList<>(n);

        for (int i = 0; i < n; i++) {

            CacheKey key = evictNext();
            if (key == null) {
                break;
            }
            evicted.add(key);
        }

        return evicted;
    }

    /**
     * Stop tracking an entry that left the cache, for example by an invalidation or an eviction.
     *
     * @param key the entry key.
     * @return {@code true} if the policy tracked the entry.
     */
    boolean reset(CacheKey key);

    /**
     * Stop tracking all entries: the cache was flushed.
     *
     * @return the number of entries the policy tracked.
     */
    int resetAll();

    /**
     * Return the default policy: least recently used first, once the cache holds more than its maximum number of entries.
     *
     * @return a function creating the LRU policy of a cache.
     */
    static Function<Cache<?>, EvictionPolicy> lru() {
        return LruEvictionPolicy::new;
    }

    /**
     * The kind of an {@link EvictionPolicy}.
     *
     * @since 8.0
     */
    enum EvictionType {

        /**
         * Based on the time of access, for example LRU.
         */
        AGE,

        /**
         * Based on the frequency of access, for example LFU.
         */
        FREQ,

        /**
         * Based on time and frequency of access, for example CLOCK.
         */
        HYBR,

        /**
         * Based on neither the time nor the frequency of access, for example FIFO.
         */
        MISC

    }

}
