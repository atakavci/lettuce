/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * One slot of a {@link ClientSideCache}. It starts as a placeholder that remembers which reads reserved it and becomes an entry
 * once it holds one raw reply. Accessed only under the lock of the owning store.
 */
class CacheEntry {

    final CacheKey key;

    final List<ByteBuffer> redisKeys;

    private final List<Long> reservations = new ArrayList<>(1);

    private byte[] reply;

    CacheEntry(CacheKey key, List<ByteBuffer> redisKeys) {
        this.key = key;
        this.redisKeys = redisKeys;
    }

    /**
     * @return {@code true} while no reply is stored.
     */
    boolean isPlaceholder() {
        return reply == null;
    }

    /**
     * @return the stored raw reply, {@code null} while this is a placeholder.
     */
    byte[] getReply() {
        return reply;
    }

    void reserve(long reservation) {
        reservations.add(reservation);
    }

    /**
     * @return {@code true} if {@code reservation} was registered with this placeholder.
     */
    boolean release(long reservation) {
        return reservations.remove(Long.valueOf(reservation));
    }

    boolean hasReservations() {
        return !reservations.isEmpty();
    }

    void store(byte[] reply) {
        this.reply = reply;
        this.reservations.clear();
    }

}
