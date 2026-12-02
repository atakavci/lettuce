/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.metadata;

/**
 * Decides whether a command call may be cached at all. Eligibility always wins over the application's caching intent.
 *
 * @since 8.0
 */
@FunctionalInterface
public interface EligibilityAlgorithm {

    /**
     * Decide whether a call may be cached.
     *
     * @param record the record of the command, {@code null} if the metadata source does not know the command.
     * @param invocation the call, never {@code null}.
     * @return {@code true} if the call may be cached.
     */
    boolean isEligible(CommandMetadata record, CommandInvocation invocation);

    /**
     * Return the interim default algorithm: a built-in list of eligible commands, matched by name.
     *
     * @return the built-in algorithm.
     */
    static EligibilityAlgorithm builtin() {
        return BuiltinEligibility.INSTANCE;
    }

}
