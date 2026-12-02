/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.util.AttributeKey;

/**
 * Capability of a command that takes part in its own wire handling. {@link CommandHandler} honors it for every command that
 * carries it, directly or through one of its {@link DecoratedCommand wrappers}: it asks the command before each physical write
 * and hands it the raw bytes of its reply. It does so only on a channel that carries {@link #ENABLED_KEY}; on any other channel
 * a command with this capability is handled like every other command, and neither method is called.
 * <p>
 * Both methods are called on the event loop of the connection that carries the command. This interface is part of the internal
 * API.
 *
 * @since 8.0
 */
public interface WireAware {

    /**
     * Channel attribute that tells {@link CommandHandler} to honor this capability on that channel. Whoever makes a physical
     * connection ready for such commands sets it to {@code true} during the handshake. Absent on a new channel, so a connection
     * that is not prepared for wire-aware commands does not look for them.
     */
    AttributeKey<Boolean> ENABLED_KEY = AttributeKey.valueOf("lettuce.wireAware.enabled");

    /**
     * Called for every physical write attempt of this command, before it is written. Retries and replays after a reconnect are
     * write attempts of their own.
     * <p>
     * The command may return another command to write directly ahead of itself. The two are written together, so no other
     * command can come between them. The handler consumes the reply to the returned command; that command is exempt from
     * request-queue validation, latency metrics and tracing, and it is never re-queued after a connection loss, because the
     * next write attempt asks again.
     *
     * @param channel the channel that carries this write attempt, never {@code null}.
     * @return a command to write directly ahead of this one, or {@code null} if this command goes alone.
     */
    RedisCommand<?, ?, ?> beforeWrite(Channel channel);

    /**
     * Called after each decode step with the raw reply bytes that step consumed for this command. A reply may arrive in several
     * steps. Only bytes of this command's own reply are passed, never those of a push message.
     *
     * @param buffer the read buffer; its content is valid only during this call.
     * @param index the index of the first consumed byte.
     * @param length the number of consumed bytes, greater than zero.
     */
    void onReplyBytes(ByteBuf buffer, int index, int length);

}
