/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.IntSupplier;

import io.lettuce.core.Delegating;
import io.lettuce.core.RedisChannelWriter;
import io.lettuce.core.RedisException;
import io.lettuce.core.internal.LettuceAssert;
import io.lettuce.core.metadata.CommandInvocation;
import io.lettuce.core.metadata.CommandMetadata;
import io.lettuce.core.metadata.CommandMetadataSource;
import io.lettuce.core.metadata.EligibilityAlgorithm;
import io.lettuce.core.output.CommandOutput;
import io.lettuce.core.output.KeyStreamingOutput;
import io.lettuce.core.output.KeyValueStreamingOutput;
import io.lettuce.core.output.ScoredValueStreamingOutput;
import io.lettuce.core.output.ValueStreamingOutput;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.CommandArgsAccessor;
import io.lettuce.core.protocol.CommandKeyword;
import io.lettuce.core.protocol.CommandType;
import io.lettuce.core.protocol.CommandWrapper;
import io.lettuce.core.protocol.CompleteableCommand;
import io.lettuce.core.protocol.ConnectionFacade;
import io.lettuce.core.protocol.ProtocolKeyword;
import io.lettuce.core.protocol.ProtocolVersion;
import io.lettuce.core.protocol.RedisCommand;
import io.lettuce.core.protocol.RedisStateMachine;
import io.lettuce.core.protocol.TransactionalCommand;
import io.lettuce.core.resource.ClientResources;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

/**
 * The outermost command writer of a connection with client-side caching. It takes one decision per command at dispatch, on the
 * caller's thread: not handled by the cache, cached, or sent to the server without caching. It answers a hit itself by
 * replaying the stored raw reply through the normal decoder; nothing is routed or written for a hit. On a miss it reserves a
 * placeholder and hands the read, wrapped in a {@link CachingCommand}, to the writer it wraps.
 *
 * @since 8.0
 */
public class CachingChannelWriter implements RedisChannelWriter, Delegating<RedisChannelWriter> {

    private final RedisChannelWriter delegate;

    private final AbstractCache<?> cache;

    private final CachingMode mode;

    private final CachingIntent intent;

    private final CommandMetadataSource commandMetadata;

    private final EligibilityAlgorithm eligibility;

    private final AtomicInteger pendingSelects = new AtomicInteger();

    private volatile IntSupplier database = () -> 0;

    private volatile int selectedDatabase = -1;

    private volatile boolean autoFlush = true;

    /**
     * Create a new caching writer.
     *
     * @param delegate the writer to wrap, must not be {@code null}.
     * @param cache the cache of the owning connection, must not be {@code null}.
     * @param options the caching options, must not be {@code null}.
     */
    public CachingChannelWriter(RedisChannelWriter delegate, AbstractCache<?> cache, ClientSideCachingOptions options) {

        LettuceAssert.notNull(delegate, "RedisChannelWriter must not be null");
        LettuceAssert.notNull(cache, "Cache must not be null");
        LettuceAssert.notNull(options, "ClientSideCachingOptions must not be null");

        this.delegate = delegate;
        this.cache = cache;
        this.mode = options.getMode();
        this.intent = options.getIntent();
        this.commandMetadata = options.getCommandMetadata();
        this.eligibility = options.getEligibility();
    }

    /**
     * Set the supplier of the database index the connection is initially bound to. The index is part of every cache key.
     *
     * @param database the supplier, must not be {@code null}.
     */
    public void setDatabaseSupplier(IntSupplier database) {

        LettuceAssert.notNull(database, "Database supplier must not be null");
        this.database = database;
    }

    @Override
    public <K, V, T> RedisCommand<K, V, T> write(RedisCommand<K, V, T> command) {

        LettuceAssert.notNull(command, "Command must not be null");

        ProtocolKeyword type = command.getType();
        CommandArgs<K, V> args = command.getArgs();

        if (is(type, CommandType.CLIENT) && isTrackingControl(args)) {

            command.completeExceptionally(new RedisException(
                    "CLIENT TRACKING and CLIENT CACHING are managed by the connection when client-side caching is enabled"));
            return command;
        }

        if (is(type, CommandType.SELECT)) {
            trackSelect(command);
            return delegate.write(command);
        }

        if (!isCandidate(command, args)) {
            return delegate.write(command);
        }

        ProtocolKeyword subcommand = CommandArgsAccessor.getFirstKeyword(args);
        CommandMetadata record = commandMetadata.resolve(type, subcommand);

        if (!eligibility.isEligible(record, new CommandInvocation(type, subcommand, args))) {
            return delegate.write(command);
        }

        List<K> keys = CommandArgsAccessor.getKeys(args);
        if (keys.isEmpty()) {
            // nothing the server could invalidate the reply by
            return delegate.write(command);
        }

        CachingDecision decision = decide(type, subcommand, keys);

        if (decision.getType() == CachingDecision.Type.SERVER_ONLY) {

            if (decision.getPrefix() == CachingPrefix.NONE) {
                return delegate.write(command);
            }

            return delegate.write(new CachingCommand<>(command, decision, cache, null, 0));
        }

        CacheKey cacheKey = CacheKey.create(type, args, currentDatabase());
        CacheEntry entry = cache.get(cacheKey);
        // null as well if the entry was dropped since the lookup
        byte[] reply = entry == null ? null : entry.getReply();

        if (reply != null) {
            replay(command, cacheKey, reply);
            return command;
        }

        long placeholder = cache.reserve(cacheKey);

        try {
            return delegate.write(new CachingCommand<>(command, decision, cache, cacheKey, placeholder));
        } catch (RuntimeException e) {
            cache.release(cacheKey, placeholder);
            throw e;
        }
    }

    /**
     * Batches are written as they are: a command dispatched in a batch is never cached.
     */
    @Override
    public <K, V> Collection<RedisCommand<K, V, ?>> write(Collection<? extends RedisCommand<K, V, ?>> commands) {

        LettuceAssert.notNull(commands, "Commands must not be null");

        for (RedisCommand<K, V, ?> command : commands) {
            if (is(command.getType(), CommandType.SELECT)) {
                trackSelect(command);
            }
        }

        return delegate.write(commands);
    }

    /**
     * Take the decision for an eligible read from the mode and the optional intent.
     */
    private <K> CachingDecision decide(ProtocolKeyword type, ProtocolKeyword subcommand, List<K> keys) {

        Boolean wanted = null;

        if (intent != null) {
            wanted = intent.test(type, subcommand, Collections.unmodifiableList(keys));
        }

        switch (mode) {

            case OPTIN:
                return Boolean.TRUE.equals(wanted) ? CachingDecision.lookupAndStore(CachingPrefix.YES)
                        : CachingDecision.serverOnly(CachingPrefix.NONE);

            case OPTOUT:
                return Boolean.FALSE.equals(wanted) ? CachingDecision.serverOnly(CachingPrefix.NO)
                        : CachingDecision.lookupAndStore(CachingPrefix.NONE);

            default:
                return Boolean.FALSE.equals(wanted) ? CachingDecision.serverOnly(CachingPrefix.NONE)
                        : CachingDecision.lookupAndStore(CachingPrefix.NONE);
        }
    }

    /**
     * Check the shape of a command: commands the cache never handles are left alone before eligibility is asked.
     */
    private boolean isCandidate(RedisCommand<?, ?, ?> command, CommandArgs<?, ?> args) {

        if (args == null || !autoFlush || pendingSelects.get() != 0 || command.isDone()) {
            // no arguments, a manual pipeline, a database switch in flight, or nothing left to do
            return false;
        }

        CommandOutput<?, ?, ?> output = command.getOutput();

        if (output == null || isStreamingOutput(output)) {
            return false;
        }

        // commands inside MULTI
        return CommandWrapper.unwrap(command, TransactionalCommand.class) == null;
    }

    private static boolean isStreamingOutput(CommandOutput<?, ?, ?> output) {
        return output instanceof KeyStreamingOutput || output instanceof ValueStreamingOutput
                || output instanceof KeyValueStreamingOutput || output instanceof ScoredValueStreamingOutput;
    }

    private static boolean isTrackingControl(CommandArgs<?, ?> args) {

        if (args == null) {
            return false;
        }

        ProtocolKeyword keyword = CommandArgsAccessor.getFirstKeyword(args);
        return keyword == CommandKeyword.TRACKING || keyword == CommandKeyword.CACHING;
    }

    private static boolean is(ProtocolKeyword type, CommandType expected) {
        return type == expected || (!(type instanceof CommandType) && expected.name().equalsIgnoreCase(type.toString()));
    }

    /**
     * Answer a hit: replay the stored raw reply through the normal decoder into the command's own output and complete it.
     */
    private <K, V, T> void replay(RedisCommand<K, V, T> command, CacheKey cacheKey, byte[] reply) {

        RedisStateMachine stateMachine = new RedisStateMachine();
        stateMachine.setProtocolVersion(ProtocolVersion.RESP3);

        ByteBuf buffer = Unpooled.wrappedBuffer(reply);

        try {
            if (stateMachine.decode(buffer, command.getOutput(), command::completeExceptionally) && !buffer.isReadable()) {
                command.complete();
            } else {
                cache.delete(cacheKey);
                command.completeExceptionally(new RedisException("Cannot replay the cached reply for " + cacheKey));
            }
        } catch (RuntimeException e) {
            cache.delete(cacheKey);
            command.completeExceptionally(e);
        } finally {
            buffer.release();
        }
    }

    /**
     * Follow a {@code SELECT}: the database index is part of the cache key, and it is unknown while a switch is in flight.
     * Until the switch completes, no command is looked up or stored.
     */
    @SuppressWarnings({ "unchecked", "rawtypes" })
    private void trackSelect(RedisCommand<?, ?, ?> command) {

        if (!(command instanceof CompleteableCommand)) {
            return;
        }

        Long requested = command.getArgs() == null ? null : CommandArgsAccessor.getFirstInteger(command.getArgs());

        pendingSelects.incrementAndGet();

        BiConsumer<Object, Throwable> onComplete = (status, throwable) -> {

            if (throwable == null && requested != null && "OK".equals(status)) {
                selectedDatabase = requested.intValue();
            }
            pendingSelects.decrementAndGet();
        };

        ((CompleteableCommand) command).onComplete(onComplete);
    }

    private int currentDatabase() {

        int selected = selectedDatabase;
        return selected >= 0 ? selected : database.getAsInt();
    }

    @Override
    public void close() {
        delegate.close();
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        return delegate.closeAsync();
    }

    @Override
    public void setConnectionFacade(ConnectionFacade connection) {
        delegate.setConnectionFacade(connection);
    }

    @Override
    public void setAutoFlushCommands(boolean autoFlush) {
        this.autoFlush = autoFlush;
        delegate.setAutoFlushCommands(autoFlush);
    }

    @Override
    public void flushCommands() {
        delegate.flushCommands();
    }

    @Override
    public ClientResources getClientResources() {
        return delegate.getClientResources();
    }

    @Override
    public RedisChannelWriter getDelegate() {
        return delegate;
    }

}
