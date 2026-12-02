/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.metadata;

import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import io.lettuce.core.protocol.ProtocolKeyword;

/**
 * Interim {@link CommandMetadataSource} producing name-only records.
 */
enum NameOnlyCommandMetadataSource implements CommandMetadataSource {

    INSTANCE;

    private final Map<String, CommandMetadata> records = new ConcurrentHashMap<>();

    @Override
    public CommandMetadata resolve(ProtocolKeyword command, ProtocolKeyword subcommand) {

        String name = command.toString();
        if (subcommand != null) {
            name = name + "|" + subcommand;
        }

        return records.computeIfAbsent(name, it -> new CommandMetadata(it.toUpperCase(Locale.ROOT)));
    }

}
