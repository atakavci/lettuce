/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.metadata;

import io.lettuce.core.internal.LettuceAssert;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.ProtocolKeyword;

/**
 * A view of one command call: its type, its leading keyword and its arguments.
 *
 * @since 8.0
 */
public class CommandInvocation {

    private final ProtocolKeyword type;

    private final ProtocolKeyword firstKeyword;

    private final CommandArgs<?, ?> args;

    /**
     * Create a new view.
     *
     * @param type the command type, must not be {@code null}.
     * @param firstKeyword the first argument if it is a keyword, {@code null} otherwise.
     * @param args the command arguments, may be {@code null}.
     */
    public CommandInvocation(ProtocolKeyword type, ProtocolKeyword firstKeyword, CommandArgs<?, ?> args) {

        LettuceAssert.notNull(type, "Command type must not be null");
        this.type = type;
        this.firstKeyword = firstKeyword;
        this.args = args;
    }

    /**
     * @return the command type.
     */
    public ProtocolKeyword getType() {
        return type;
    }

    /**
     * @return the first argument if it is a keyword, {@code null} otherwise.
     */
    public ProtocolKeyword getFirstKeyword() {
        return firstKeyword;
    }

    /**
     * @return the command arguments, may be {@code null}.
     */
    public CommandArgs<?, ?> getArgs() {
        return args;
    }

}
