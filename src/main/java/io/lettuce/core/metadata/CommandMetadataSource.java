/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.metadata;

import io.lettuce.core.protocol.ProtocolKeyword;

/**
 * Looks up the {@link CommandMetadata} record of a command.
 *
 * @since 8.0
 */
@FunctionalInterface
public interface CommandMetadataSource {

    /**
     * Resolve the record of a command.
     *
     * @param command the command type, must not be {@code null}.
     * @param subcommand the subcommand, {@code null} if the command has none.
     * @return the record, or {@code null} if the command is unknown to this source.
     */
    CommandMetadata resolve(ProtocolKeyword command, ProtocolKeyword subcommand);

    /**
     * Return the interim default source. It produces name-only records for every command.
     *
     * @return the name-only source.
     */
    static CommandMetadataSource nameOnly() {
        return NameOnlyCommandMetadataSource.INSTANCE;
    }

}
