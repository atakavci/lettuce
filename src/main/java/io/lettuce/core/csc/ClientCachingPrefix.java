/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.output.StatusOutput;
import io.lettuce.core.protocol.Command;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.CommandHandler;
import io.lettuce.core.protocol.CommandKeyword;
import io.lettuce.core.protocol.CommandType;

/**
 * The {@code CLIENT CACHING YES|NO} command that {@link CommandHandler} writes directly ahead of a {@link CachingCommand}. Its
 * reply is consumed by the handler and never reaches the application. An error reply is swallowed and counted, and the read it
 * belongs to is no longer stored. A prefix is never re-queued on its own after a connection loss.
 */
class ClientCachingPrefix extends Command<String, String, String> {

    private final CachingCommand<?, ?, ?> target;

    ClientCachingPrefix(CachingCommand<?, ?, ?> target, boolean caching) {

        super(CommandType.CLIENT, new StatusOutput<>(StringCodec.UTF8), new CommandArgs<>(StringCodec.UTF8)
                .add(CommandKeyword.CACHING).add(caching ? CommandKeyword.YES : CommandKeyword.NO));
        this.target = target;
    }

    /**
     * @return the read this prefix belongs to.
     */
    CachingCommand<?, ?, ?> getTarget() {
        return target;
    }

    @Override
    public void complete() {

        if (getOutput().hasError()) {
            target.prefixRefused();
        }

        super.complete();
    }

}
