/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.util.Arrays;

import io.lettuce.core.internal.LettuceAssert;
import io.lettuce.core.output.CommandOutput;
import io.lettuce.core.protocol.CommandHandler;
import io.lettuce.core.protocol.CommandWrapper;
import io.lettuce.core.protocol.CompleteableCommand;
import io.lettuce.core.protocol.RedisCommand;
import io.lettuce.core.protocol.WireAware;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.util.internal.logging.InternalLogger;
import io.netty.util.internal.logging.InternalLoggerFactory;

/**
 * Command wrapper that carries the caching decision taken at dispatch to the wire layer. It is {@link WireAware}: for every
 * write attempt it checks the armed mode of the connection and asks {@link CommandHandler} to write the {@code CLIENT CACHING}
 * prefix ahead of it, and it keeps the raw reply bytes the handler passes to it. On completion the reply is stored into the
 * placeholder this read reserved, or that placeholder is removed.
 * <p>
 * Internal use. Routing, endpoints and the command handler between the caching writer and the wire stay unaware of the cache.
 *
 * @param <K> Key type.
 * @param <V> Value type.
 * @param <T> Command output type.
 * @since 8.0
 */
class CachingCommand<K, V, T> extends CommandWrapper<K, V, T> implements WireAware {

    /**
     * Channel attribute holding the <em>armed mode</em> of a physical connection: the client-side caching tracking mode the
     * server accepted during the handshake. Absent while the connection is not armed. A new channel starts unarmed.
     */

    private static final InternalLogger logger = InternalLoggerFactory.getInstance(CachingCommand.class);

    private final CachingDecision decision;

    private final CacheStore<?, ?> cache;

    private final CacheKey cacheKey;

    private final long placeholder;

    // capture state is confined to the event loop of the connection that currently carries the command
    private byte[] capture;

    private int captured;

    /**
     * Create a new wrapper.
     *
     * @param command the command to wrap, must not be {@code null}.
     * @param decision the decision taken at dispatch, must not be {@code null}.
     * @param cache the store to fill, must not be {@code null}.
     * @param cacheKey the key of the request, {@code null} if the read reserved no placeholder.
     * @param placeholder the identifier of the placeholder this read reserved; ignored if {@code cacheKey} is {@code null}.
     */
    @SuppressWarnings("unchecked")
    public CachingCommand(RedisCommand<K, V, T> command, CachingDecision decision, CacheStore<?, ?> cache, CacheKey cacheKey,
            long placeholder) {

        super(command);

        LettuceAssert.notNull(decision, "CachingDecision must not be null");
        LettuceAssert.notNull(cache, "CacheStore must not be null");

        this.decision = decision;
        this.cache = cache;
        this.cacheKey = cacheKey;
        this.placeholder = placeholder;

        if (cacheKey != null && command instanceof CompleteableCommand) {

            // a timeout or cancel issued by the caller completes the wrapped command without passing this wrapper
            ((CompleteableCommand<T>) command).onComplete((value, throwable) -> {
                if (throwable != null) {
                    releasePlaceholder();
                }
            });
        }
    }

    /**
     * @return the decision taken at dispatch.
     */
    public CachingDecision getDecision() {
        return decision;
    }

    @Override
    public RedisCommand<?, ?, ?> beforeWrite(Channel channel) {
        return prepareWrite(channel.attr(CachingMode.ARMED_MODE_KEY).get());
    }

    /**
     * Prepare this command for one write attempt on a physical connection.
     *
     * @param armedMode the armed mode of the connection that carries the attempt, {@code null} if it is not armed.
     * @return the {@code CLIENT CACHING} prefix to write directly ahead of this command, or {@code null} if it goes alone.
     */
    ClientCachingPrefix prepareWrite(CachingMode armedMode) {

        capture = null;
        captured = 0;

        if (armedMode == null) {
            // not armed: no prefix and no storing
            decision.notStorable();
            return null;
        }

        CachingPrefix prefix = decision.getPrefix();

        if (prefix == CachingPrefix.YES) {

            if (armedMode != CachingMode.OPTIN) {
                decision.notStorable();
                return null;
            }
            return new ClientCachingPrefix(this, true);
        }

        if (prefix == CachingPrefix.NO) {
            return armedMode == CachingMode.OPTOUT ? new ClientCachingPrefix(this, false) : null;
        }

        return null;
    }

    /**
     * Keep the raw reply bytes consumed by one decode step.
     */
    @Override
    public void onReplyBytes(ByteBuf buffer, int index, int length) {

        if (length <= 0 || !decision.isStorable()) {
            return;
        }

        if (capture == null) {
            capture = new byte[length];
        } else if (capture.length - captured < length) {
            capture = Arrays.copyOf(capture, Math.max(capture.length * 2, captured + length));
        }

        buffer.getBytes(index, capture, captured, length);
        captured += length;
    }

    /**
     * Record that the server refused the {@code CLIENT CACHING} prefix of this read. The read still completes; its reply is not
     * stored.
     */
    void prefixRefused() {

        decision.notStorable();
        cache.recordRefusedPrefix();
    }

    /**
     * Complete this command. The reply is stored into the placeholder this read reserved, or that placeholder is removed,
     * before the caller is notified.
     */
    @Override
    public void complete() {

        storeOrRelease();
        super.complete();
    }

    private void storeOrRelease() {

        if (cacheKey == null) {
            return;
        }

        try {
            CommandOutput<K, V, T> output = getOutput();

            if (decision.isStorable() && captured > 0 && output != null && !output.hasError() && !isDone()) {

                byte[] reply = captured == capture.length ? capture : Arrays.copyOf(capture, captured);
                cache.fill(cacheKey, placeholder, reply);
            } else {
                cache.release(cacheKey, placeholder);
            }
        } catch (RuntimeException e) {
            logger.warn("Cannot store reply in the client-side cache: {}", e.toString(), e);
            releasePlaceholder();
        } finally {
            capture = null;
            captured = 0;
        }
    }

    @Override
    protected void doOnError(Throwable throwable) {
        releasePlaceholder();
    }

    private void releasePlaceholder() {

        if (cacheKey == null) {
            return;
        }

        try {
            cache.release(cacheKey, placeholder);
        } catch (RuntimeException e) {
            logger.warn("Cannot release client-side cache placeholder: {}", e.toString(), e);
        }
    }

}
