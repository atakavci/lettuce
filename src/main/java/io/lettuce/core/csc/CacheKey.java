/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.CommandArgsAccessor;
import io.lettuce.core.protocol.ProtocolKeyword;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

/**
 * Identifies one cached request: the command, its exact encoded arguments and the database index. Two keys are equal if all
 * three are.
 * <p>
 * A key also names the Redis keys the request reads, which is what a {@link Cache} needs to drop the reply when one of them
 * changes. Only the client creates keys.
 *
 * @since 8.0
 */
public final class CacheKey {

    private static final byte[] NO_ARGS = new byte[0];

    private final byte[] command;

    private final byte[] args;

    private final int db;

    private final int hash;

    // where the Redis keys come from until they are asked for; a lookup that hits never asks. Guarded by this.
    private CommandArgs<?, ?> redisKeySource;

    // guarded by this
    private List<ByteBuffer> redisKeys;

    // the reads in flight that reserved the request of this key; accessed only under the lock of the cache that knows the key
    private List<Long> reservations;

    private CacheKey(byte[] command, byte[] args, int db, CommandArgs<?, ?> redisKeySource) {

        this.command = command;
        this.args = args;
        this.db = db;
        this.redisKeySource = redisKeySource;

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
            return new CacheKey(type.getBytes(), NO_ARGS, db, null);
        }

        ByteBuf buffer = Unpooled.buffer(64);
        try {
            args.encode(buffer);
            byte[] encoded = new byte[buffer.readableBytes()];
            buffer.readBytes(encoded);
            return new CacheKey(type.getBytes(), encoded, db, args);
        } finally {
            buffer.release();
        }
    }

    /**
     * Return the command of the request.
     *
     * @return the command name as it is sent to the server.
     */
    public String getCommand() {
        return new String(command, StandardCharsets.US_ASCII);
    }

    /**
     * Return the Redis keys the request reads, in the order the command names them.
     *
     * @return the Redis keys in their encoded form, as an {@code invalidate} push carries them; empty if the request reads no
     *         key. The list and its buffers belong to the caller.
     */
    public List<ByteBuffer> getRedisKeys() {

        List<ByteBuffer> keys = resolveRedisKeys();

        if (keys.isEmpty()) {
            return Collections.emptyList();
        }

        List<ByteBuffer> result = new ArrayList<>(keys.size());

        for (ByteBuffer key : keys) {
            // a view of its own, so a caller cannot move the position of the buffer kept here
            result.add(key.asReadOnlyBuffer());
        }

        return result;
    }

    /**
     * Encode the Redis keys on first use and let go of the command arguments they come from.
     */
    private synchronized List<ByteBuffer> resolveRedisKeys() {

        if (redisKeys == null) {

            CommandArgs<?, ?> source = redisKeySource;
            List<ByteBuffer> keys = Collections.emptyList();

            if (source != null) {

                List<ByteBuffer> encoded = CommandArgsAccessor.encodeKeys(source);
                keys = new ArrayList<>(encoded.size());

                for (ByteBuffer key : encoded) {
                    keys.add(copy(key));
                }
            }

            redisKeys = keys;
            redisKeySource = null;
        }

        return redisKeys;
    }

    /**
     * Copy a key: a codec may hand out a buffer that shares the bytes of the application's key.
     */
    private static ByteBuffer copy(ByteBuffer source) {

        ByteBuffer duplicate = source.duplicate();
        byte[] bytes = new byte[duplicate.remaining()];
        duplicate.get(bytes);
        return ByteBuffer.wrap(bytes).asReadOnlyBuffer();
    }

    /**
     * Add the reservation of a read in flight. Reservations are kept on the key instance a cache knows the request by; they are
     * not part of what makes two keys equal.
     *
     * @param reservation the identifier of the reservation.
     */
    void reserve(long reservation) {

        if (reservations == null) {
            reservations = new ArrayList<>(1);
        }

        reservations.add(reservation);
    }

    /**
     * Give up the reservation of a read in flight.
     *
     * @param reservation the identifier of the reservation.
     * @return {@code true} if this key held the reservation.
     */
    boolean release(long reservation) {
        return reservations != null && reservations.remove(Long.valueOf(reservation));
    }

    /**
     * Give up every reservation.
     */
    void releaseAll() {
        reservations = null;
    }

    /**
     * Check whether a read in flight still holds a reservation of this key.
     *
     * @return {@code true} if at least one reservation is left.
     */
    boolean isReserved() {
        return reservations != null && !reservations.isEmpty();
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
