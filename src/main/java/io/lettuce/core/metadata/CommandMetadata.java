/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.metadata;

import io.lettuce.core.internal.LettuceAssert;

/**
 * The record of one Redis command. The name is the only guaranteed field; later tasks add flags and key specifications.
 *
 * @since 8.0
 */
public class CommandMetadata {

    private final String name;

    /**
     * Create a new record.
     *
     * @param name the upper-case command name, {@code COMMAND|SUBCOMMAND} for a subcommand; must not be {@code null}.
     */
    public CommandMetadata(String name) {

        LettuceAssert.notNull(name, "Name must not be null");
        this.name = name;
    }

    /**
     * @return the upper-case command name, {@code COMMAND|SUBCOMMAND} for a subcommand.
     */
    public String getName() {
        return name;
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + " [name=" + name + "]";
    }

}
