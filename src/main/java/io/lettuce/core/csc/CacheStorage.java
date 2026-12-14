/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

/**
 * Where the built-in {@link Cache} keeps the raw replies it stores. An application can replace it through
 * {@link CacheFactory#builtin(java.util.function.Supplier)}, for example to keep replies off-heap.
 * <p>
 * The cache that uses a storage keeps everything else: the index by Redis key, the counters and the calls to the
 * {@link EvictionPolicy}.
 * <p>
 * One storage belongs to one cache. A storage must be thread-safe: the cache calls {@link #put(CacheKey, byte[])} and
 * {@link #remove(CacheKey)} while it holds its lock, but it calls the other methods without that lock as well, and so does a
 * {@link CacheEntry} of the cache. A storage must be fast, must not block and must not call the cache.
 * <p>
 * A storage should keep a reply until it is told to remove it; the eviction policy decides when an entry leaves the cache. If a
 * storage drops a reply on its own, the cache treats the next lookup of that request as a miss.
 *
 * @since 8.0
 */
public interface CacheStorage {

    /**
     * Return the reply kept for a request.
     *
     * @param key the request key.
     * @return the reply as it was handed to {@link #put(CacheKey, byte[])}, or {@code null} if none is kept.
     */
    byte[] get(CacheKey key);

    /**
     * Keep the reply of a request, replacing one already kept for it. The array must not be changed.
     *
     * @param key the request key.
     * @param reply the raw reply bytes.
     */
    void put(CacheKey key, byte[] reply);

    /**
     * Remove the reply kept for a request.
     *
     * @param key the request key.
     * @return {@code true} if a reply was kept for the request.
     */
    boolean remove(CacheKey key);

    /**
     * Remove every reply: the cache was flushed.
     */
    void clear();

    /**
     * Return the number of replies kept.
     *
     * @return the number of replies kept.
     */
    int size();

}
