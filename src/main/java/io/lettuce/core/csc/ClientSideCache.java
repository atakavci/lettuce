/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

/**
 * The client-side cache of one outermost connection, as the application sees it. The cache stores the reply of each cached read
 * and is emptied by the server's {@code invalidate} pushes, by a lost connection and through this interface.
 * <p>
 * Entries have no TTL: an entry lives until it is invalidated, evicted or flushed. Obtain the cache of a connection through
 * {@link io.lettuce.core.api.StatefulConnection#getClientSideCache()}.
 *
 * @param <K> Key type.
 * @param <V> Value type.
 * @since 8.0
 */
public interface ClientSideCache<K, V> {

    /**
     * Drop everything, placeholders of reads in flight included.
     */
    void flush();

    /**
     * Drop every cached reply that names the given Redis key.
     *
     * @param key the Redis key, must not be {@code null}.
     */
    void evictByRedisKey(K key);

    /**
     * Drop every cached reply that names one of the given Redis keys.
     *
     * @param keys the Redis keys, must not be {@code null}.
     */
    void evictByRedisKey(Iterable<K> keys);

    /**
     * Return the number of stored replies. Placeholders of reads in flight do not count.
     *
     * @return the number of stored replies.
     */
    int size();

    /**
     * Return the counters of this cache.
     *
     * @return the counters of this cache.
     */
    CacheStatistics statistics();

}
