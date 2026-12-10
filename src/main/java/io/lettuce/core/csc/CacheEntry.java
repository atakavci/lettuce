/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

/**
 * An entry of a {@link Cache}: the reply stored for one request. A cache returns an entry from {@link Cache#get(CacheKey)},
 * {@link Cache#set(CacheKey, byte[])} and {@link Cache#delete(CacheKey)}.
 * <p>
 * An entry does not have to hold the reply itself. It may ask its cache whenever it is asked, so what it returns can change
 * while the caller holds it: an entry that was valid is no longer valid once the cache dropped the reply.
 * <p>
 * An implementation must be thread-safe. No method may block or throw.
 *
 * @since 8.0
 * @see Cache
 */
public interface CacheEntry {

    /**
     * Return the key of the request this entry belongs to.
     *
     * @return the request key, never {@code null}.
     */
    CacheKey getKey();

    /**
     * Return the reply of the request.
     *
     * @return the raw reply bytes exactly as they were handed to {@link Cache#set(CacheKey, byte[])}, or {@code null} if this
     *         entry is not valid. The array must not be changed.
     */
    byte[] getReply();

    /**
     * Check whether the cache holds a reply for the request of this entry.
     *
     * @return {@code true} if a reply is stored for the request.
     */
    boolean isValid();

}
