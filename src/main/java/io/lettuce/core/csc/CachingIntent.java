/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.util.List;

import io.lettuce.core.protocol.ProtocolKeyword;

/**
 * Application predicate that decides whether an eligible read is cached. Eligibility always wins: the predicate is asked only
 * for commands that may be cached at all.
 *
 * @since 8.0
 */
@FunctionalInterface
public interface CachingIntent {

    /**
     * Decide whether to cache a read.
     *
     * @param command the command type, never {@code null}.
     * @param subcommand the subcommand, {@code null} if the command has none.
     * @param keys the keys the command names, as passed to the command API; never {@code null}.
     * @return {@code true} to cache the read, {@code false} to send it to the server without caching.
     */
    boolean test(ProtocolKeyword command, ProtocolKeyword subcommand, List<?> keys);

}
