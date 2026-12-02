/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.ProtocolKeyword;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

/**
 * Identifies one cached request: the command, its exact encoded arguments and the database index. Opaque to applications; only
 * {@link #equals(Object)}, {@link #hashCode()} and {@link #toString()} are public.
 *
 * @since 8.0
 */
public final class CacheKey {

    private static final byte[] NO_ARGS = new byte[0];

    private final byte[] command;

    private final byte[] args;

    private final int db;

    private final int hash;

    private CacheKey(byte[] command, byte[] args, int db) {

        this.command = command;
        this.args = args;
        this.db = db;

        int result = Arrays.hashCode(command);
        result = 31 * result + Arrays.hashCode(args);
        result = 31 * result + db;
        this.hash = result;
    }

    /**
     * Create the key of a request.
     *
     * @param type the command type.
     * @param args the command arguments, may be {@code null}.
     * @param db the database index the request runs against.
     * @return the key.
     */
    static CacheKey create(ProtocolKeyword type, CommandArgs<?, ?> args, int db) {

        if (args == null || args.count() == 0) {
            return new CacheKey(type.getBytes(), NO_ARGS, db);
        }

        ByteBuf buffer = Unpooled.buffer(64);
        try {
            args.encode(buffer);
            byte[] encoded = new byte[buffer.readableBytes()];
            buffer.readBytes(encoded);
            return new CacheKey(type.getBytes(), encoded, db);
        } finally {
            buffer.release();
        }
    }

    @Override
    public boolean equals(Object o) {

        if (this == o) {
            return true;
        }
        if (!(o instanceof CacheKey)) {
            return false;
        }

        CacheKey that = (CacheKey) o;
        return hash == that.hash && db == that.db && Arrays.equals(command, that.command) && Arrays.equals(args, that.args);
    }

    @Override
    public int hashCode() {
        return hash;
    }

    @Override
    public String toString() {
        return "CacheKey [command=" + new String(command, StandardCharsets.US_ASCII) + ", db=" + db + ", argBytes="
                + args.length + ", hash=" + Integer.toHexString(hash) + "]";
    }

}
