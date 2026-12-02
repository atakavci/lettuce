/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.nio.ByteBuffer;
import java.util.List;

/**
 * A client-side cache as the client itself sees it: the application's view, {@link ClientSideCache}, and what the client needs
 * while it dispatches reads and while replies and {@code invalidate} pushes are read from a connection.
 * <p>
 * A read is looked up at dispatch. A read that missed reserves a placeholder there; at the wire it turns that placeholder into
 * an entry, or removes it. A push evicts by the encoded key it carries.
 * <p>
 * {@link #lookup(CacheKey)}, {@link #reserve(CacheKey, List)} and {@link #evict(CacheKey)} are called on the thread that
 * dispatches a command. The other methods declared here are called on the event loop of the connection that carries the read or
 * the push. This interface is part of the internal API.
 *
 * @param <K> Key type.
 * @param <V> Value type.
 * @since 8.0
 */
public interface CacheStore<K, V> extends ClientSideCache<K, V> {

    /**
     * Look up a request. A hit is recorded with the eviction policy.
     *
     * @param key the request key.
     * @return the stored raw reply, or {@code null} on a miss.
     */
    byte[] lookup(CacheKey key);

    /**
     * Reserve a placeholder for a read that is about to be sent.
     *
     * @param key the request key.
     * @param redisKeys the encoded Redis keys the request names.
     * @return the identifier of the reservation, to be passed to {@link #fill(CacheKey, long, byte[])} or
     *         {@link #release(CacheKey, long)}.
     */
    long reserve(CacheKey key, List<ByteBuffer> redisKeys);

    /**
     * Turn the placeholder a read reserved into an entry holding its raw reply. Nothing is stored if the placeholder is gone
     * (invalidated or flushed in the meantime) or if it was not reserved by this read.
     *
     * @param key the request key.
     * @param reservation the identifier returned when the placeholder was reserved.
     * @param reply the raw reply bytes.
     */
    void fill(CacheKey key, long reservation, byte[] reply);

    /**
     * Remove the placeholder a read reserved without storing a reply.
     *
     * @param key the request key.
     * @param reservation the identifier returned when the placeholder was reserved.
     */
    void release(CacheKey key, long reservation);

    /**
     * Remove one entry.
     *
     * @param key the request key.
     */
    void evict(CacheKey key);

    /**
     * Drop every cached reply and placeholder that names the given Redis key in its encoded form, as an {@code invalidate} push
     * carries it.
     *
     * @param redisKey the encoded Redis key, must not be {@code null}.
     */
    void evictByEncodedRedisKey(ByteBuffer redisKey);

    /**
     * Count a {@code CLIENT CACHING} prefix the server refused.
     */
    void recordRefusedPrefix();

}
