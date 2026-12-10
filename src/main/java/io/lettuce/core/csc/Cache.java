/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import io.lettuce.core.internal.LettuceAssert;

/**
 * A client-side cache: the raw replies of cached reads, by {@link CacheKey}. The client stores a reply through
 * {@link #set(CacheKey, byte[])}, answers a repeated read from {@link #get(CacheKey)} and drops replies through the
 * {@code delete} methods and {@link #flush()} when the server invalidates them. A stored reply is handed out as a
 * {@link CacheEntry}.
 * <p>
 * An application obtains the cache of a connection through {@link io.lettuce.core.api.StatefulConnection#getClientSideCache()}.
 * Entries have no TTL: an entry lives until it is invalidated, evicted, deleted or flushed.
 * <p>
 * The client creates the cache of a connection through the {@link CacheFactory} of the options, so an application can supply
 * its own by extending {@link AbstractCache}. An application that only wants to keep the replies somewhere else replaces the
 * {@link CacheStorage} of the built-in cache instead, see {@link CacheFactory#builtin(java.util.function.Supplier)}.
 * <p>
 * An implementation must be thread-safe: {@link #get(CacheKey)} is called on the thread that dispatches a command, the other
 * methods on the event loop of the connection that carries a reply or an {@code invalidate} push, and an application may call
 * any of them from its own threads. No method may block or throw.
 *
 * @param <K> Key type.
 * @since 8.0
 * @see CacheFactory
 */
public interface Cache<K> {

    /**
     * Return the entry stored for a request.
     *
     * @param key the request key, must not be {@code null}.
     * @return the entry of the request, or {@code null} if no reply is stored for it.
     */
    CacheEntry get(CacheKey key);

    /**
     * Store the reply of a request, replacing one already stored for it.
     *
     * @param key the request key, must not be {@code null}. {@link CacheKey#getRedisKeys()} names the Redis keys the reply
     *        depends on.
     * @param reply the raw reply bytes, must not be {@code null}. The array must not be changed.
     * @return the entry of the request, never {@code null}. It is not {@link CacheEntry#isValid() valid} if the cache did not
     *         keep the reply.
     */
    CacheEntry set(CacheKey key, byte[] reply);

    /**
     * Check whether a reply is stored for a request.
     *
     * @param key the request key, must not be {@code null}.
     * @return {@code true} if a reply is stored for the request.
     */
    boolean hasCacheKey(CacheKey key);

    /**
     * Drop the reply stored for a request.
     *
     * @param key the request key, must not be {@code null}.
     * @return the entry that was dropped, which is no longer {@link CacheEntry#isValid() valid}, or {@code null} if no reply
     *         was stored for the request.
     */
    CacheEntry delete(CacheKey key);

    /**
     * Drop the replies stored for the given requests.
     *
     * @param keys the request keys, must not be {@code null}.
     * @return one element for each key, in the order of {@code keys}: the entry that was dropped, which is no longer
     *         {@link CacheEntry#isValid() valid}, or {@code null} if no reply was stored for that request.
     */
    default List<CacheEntry> delete(List<CacheKey> keys) {

        LettuceAssert.notNull(keys, "Keys must not be null");

        List<CacheEntry> deleted = new ArrayList<>(keys.size());

        for (CacheKey key : keys) {
            deleted.add(delete(key));
        }

        return deleted;
    }

    /**
     * Drop every stored reply that depends on the given Redis key, whatever the command.
     *
     * @param redisKey the Redis key in its encoded form, as an {@code invalidate} push carries it; must not be {@code null}.
     * @return {@code true} if at least one reply was dropped.
     */
    boolean deleteByEncodedRedisKey(ByteBuffer redisKey);

    /**
     * Drop every stored reply that depends on one of the given Redis keys, whatever the command.
     *
     * @param redisKeys the Redis keys in their encoded form, must not be {@code null}.
     * @return one element for each key, in the order of {@code redisKeys}: {@code true} if at least one reply was dropped for
     *         that key.
     */
    default List<Boolean> deleteByEncodedRedisKeys(List<ByteBuffer> redisKeys) {

        LettuceAssert.notNull(redisKeys, "Redis keys must not be null");

        List<Boolean> deleted = new ArrayList<>(redisKeys.size());

        for (ByteBuffer redisKey : redisKeys) {
            deleted.add(deleteByEncodedRedisKey(redisKey));
        }

        return deleted;
    }

    /**
     * Drop every stored reply that depends on the given Redis key, whatever the command.
     *
     * @param key the Redis key, must not be {@code null}.
     * @return {@code true} if at least one reply was dropped.
     */
    boolean deleteByRedisKey(K key);

    /**
     * Drop every stored reply that depends on one of the given Redis keys, whatever the command.
     *
     * @param keys the Redis keys, must not be {@code null}.
     * @return one element for each key, in the order of {@code keys}: {@code true} if at least one reply was dropped for that
     *         key.
     */
    default List<Boolean> deleteByRedisKey(Iterable<K> keys) {

        LettuceAssert.notNull(keys, "Keys must not be null");

        List<Boolean> deleted = new ArrayList<>();

        for (K key : keys) {
            deleted.add(deleteByRedisKey(key));
        }

        return deleted;
    }

    /**
     * Drop every stored reply.
     *
     * @return the number of replies that were dropped.
     */
    int flush();

    /**
     * Return the number of stored replies.
     *
     * @return the number of stored replies.
     */
    int getSize();

    /**
     * Return the maximum number of stored replies this cache is configured for.
     *
     * @return the maximum number of stored replies.
     */
    int getMaxSize();

    /**
     * Return the policy this cache evicts by.
     *
     * @return the eviction policy, or {@code null} if this cache evicts by means of its own.
     */
    EvictionPolicy getEvictionPolicy();

    /**
     * Return the counters of this cache. The cache counts hits, misses and evictions into them; the client counts what only it
     * can see, redundant fills and refused prefixes.
     *
     * @return the counters of this cache, never {@code null}.
     */
    CacheStatistics getStats();

}
