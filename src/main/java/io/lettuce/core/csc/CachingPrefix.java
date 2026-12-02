/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

/**
 * Which {@code CLIENT CACHING} command the wire layer writes directly ahead of a read.
 *
 * @since 8.0
 */
public enum CachingPrefix {

    /**
     * The read goes alone.
     */
    NONE,

    /**
     * {@code CLIENT CACHING YES}: the server tracks the keys of the next read ({@link CachingMode#OPTIN}).
     */
    YES,

    /**
     * {@code CLIENT CACHING NO}: the server does not track the keys of the next read ({@link CachingMode#OPTOUT}).
     */
    NO

}
