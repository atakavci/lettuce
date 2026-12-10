/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import static io.lettuce.TestTags.UNIT_TEST;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.lettuce.core.RedisChannelWriter;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.output.ValueOutput;
import io.lettuce.core.protocol.AsyncCommand;
import io.lettuce.core.protocol.Command;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.CommandHandler;
import io.lettuce.core.protocol.CommandType;
import io.lettuce.core.protocol.ConnectionFacade;
import io.lettuce.core.protocol.RedisCommand;
import io.lettuce.core.protocol.RedisStateMachine;
import io.lettuce.core.resource.ClientResources;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;

/**
 * Unit tests for the wire side of a cached read without a server: {@link CachingCommand} is prepared for a write attempt,
 * captures raw reply bytes and stores them on completion; the next read is answered by replaying those bytes.
 */
@Tag(UNIT_TEST)
class CachingCommandUnitTests {

    private static final byte[] REPLY = "$2\r\nv1\r\n".getBytes(StandardCharsets.US_ASCII);

    private final List<RedisCommand<?, ?, ?>> written = new ArrayList<>();

    @Test
    void capturedReplyIsStoredAndReplayedOnTheNextRead() {

        Fixture fixture = new Fixture(CachingMode.PLAIN, null);

        AsyncCommand<String, String, String> miss = get();
        CachingCommand<?, ?, ?> caching = fixture.writeMiss(miss);

        assertThat(caching.prepareWrite(CachingMode.PLAIN)).isNull();

        receive(caching, REPLY);

        assertThat(miss.join()).isEqualTo("v1");
        assertThat(fixture.cache.getSize()).isEqualTo(1);

        AsyncCommand<String, String, String> hit = get();
        fixture.writer.write(hit);

        // answered by the caching writer: decoded from the stored raw reply, nothing handed down
        assertThat(hit.isDone()).isTrue();
        assertThat(hit.join()).isEqualTo("v1");
        assertThat(written).hasSize(1);
        assertThat(fixture.cache.getStats().getHits()).isEqualTo(1);
    }

    @Test
    void replyArrivingInSeveralStepsIsCapturedWhole() {

        Fixture fixture = new Fixture(CachingMode.PLAIN, null);

        AsyncCommand<String, String, String> miss = get();
        CachingCommand<?, ?, ?> caching = fixture.writeMiss(miss);
        caching.prepareWrite(CachingMode.PLAIN);

        ByteBuf buffer = Unpooled.wrappedBuffer(REPLY);
        caching.onReplyBytes(buffer, 0, 4);
        caching.onReplyBytes(buffer, 4, REPLY.length - 4);
        miss.getOutput().set(StringCodec.UTF8.encodeValue("v1"));
        caching.complete();

        AsyncCommand<String, String, String> hit = get();
        fixture.writer.write(hit);

        assertThat(hit.join()).isEqualTo("v1");
    }

    @Test
    void readsTheArmedModeFromTheChannelOfTheWriteAttempt() {

        Fixture fixture = new Fixture(CachingMode.OPTIN, (command, subcommand, keys) -> true);

        EmbeddedChannel armed = new EmbeddedChannel();
        EmbeddedChannel unarmed = new EmbeddedChannel();

        try {
            armed.attr(CachingMode.ARMED_MODE_KEY).set(CachingMode.OPTIN);

            CachingCommand<?, ?, ?> caching = fixture.writeMiss(get());

            assertThat(caching.beforeWrite(armed)).isInstanceOf(ClientCachingPrefix.class);
            assertThat(caching.getDecision().isStorable()).isTrue();

            // a new physical connection starts unarmed: the same read goes alone and is no longer stored
            assertThat(caching.beforeWrite(unarmed)).isNull();
            assertThat(caching.getDecision().isStorable()).isFalse();
        } finally {
            armed.finishAndReleaseAll();
            unarmed.finishAndReleaseAll();
        }
    }

    @Test
    void connectionNotArmedGetsNoPrefixAndStoresNothing() {

        Fixture fixture = new Fixture(CachingMode.OPTIN, (command, subcommand, keys) -> true);

        AsyncCommand<String, String, String> miss = get();
        CachingCommand<?, ?, ?> caching = fixture.writeMiss(miss);

        assertThat(caching.prepareWrite(null)).isNull();
        assertThat(caching.getDecision().isStorable()).isFalse();

        receive(caching, REPLY);

        assertThat(miss.join()).isEqualTo("v1");
        assertThat(fixture.cache.getSize()).isZero();
    }

    @Test
    void optInReadGoesBehindClientCachingYes() {

        Fixture fixture = new Fixture(CachingMode.OPTIN, (command, subcommand, keys) -> true);

        CachingCommand<?, ?, ?> caching = fixture.writeMiss(get());
        ClientCachingPrefix prefix = caching.prepareWrite(CachingMode.OPTIN);

        assertThat(prefix).isNotNull();
        assertThat(prefix.getTarget()).isSameAs(caching);
        assertThat(encode(prefix)).isEqualTo("*3\r\n$6\r\nCLIENT\r\n$7\r\nCACHING\r\n$3\r\nYES\r\n");

        prefix.getOutput().set(StringCodec.UTF8.encodeValue("OK"));
        prefix.complete();
        receive(caching, REPLY);

        assertThat(fixture.cache.getSize()).isEqualTo(1);
        assertThat(fixture.cache.getStats().getRefusedPrefixes()).isZero();
    }

    @Test
    void optOutExcludedReadGoesBehindClientCachingNo() {

        Fixture fixture = new Fixture(CachingMode.OPTOUT, (command, subcommand, keys) -> false);

        CachingCommand<?, ?, ?> caching = fixture.writeMiss(get());
        ClientCachingPrefix prefix = caching.prepareWrite(CachingMode.OPTOUT);

        assertThat(prefix).isNotNull();
        assertThat(encode(prefix)).isEqualTo("*3\r\n$6\r\nCLIENT\r\n$7\r\nCACHING\r\n$2\r\nNO\r\n");

        receive(caching, REPLY);

        assertThat(fixture.cache.getSize()).isZero();
        assertThat(fixture.cache.getStats().getMisses()).isZero();
    }

    @Test
    void refusedPrefixIsCountedAndTheReplyIsNotStored() {

        Fixture fixture = new Fixture(CachingMode.OPTIN, (command, subcommand, keys) -> true);

        AsyncCommand<String, String, String> miss = get();
        CachingCommand<?, ?, ?> caching = fixture.writeMiss(miss);
        ClientCachingPrefix prefix = caching.prepareWrite(CachingMode.OPTIN);

        prefix.getOutput().setError("ERR CLIENT CACHING can be called only when the client is in tracking mode");
        prefix.complete();
        receive(caching, REPLY);

        // the application still gets its reply
        assertThat(miss.join()).isEqualTo("v1");
        assertThat(fixture.cache.getSize()).isZero();
        assertThat(fixture.cache.getStats().getRefusedPrefixes()).isEqualTo(1);
    }

    @Test
    void errorReplyIsNotStored() {

        Fixture fixture = new Fixture(CachingMode.PLAIN, null);

        AsyncCommand<String, String, String> miss = get();
        CachingCommand<?, ?, ?> caching = fixture.writeMiss(miss);
        caching.prepareWrite(CachingMode.PLAIN);

        byte[] error = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
                .getBytes(StandardCharsets.US_ASCII);
        caching.onReplyBytes(Unpooled.wrappedBuffer(error), 0, error.length);
        miss.getOutput().setError("WRONGTYPE Operation against a key holding the wrong kind of value");
        caching.complete();

        assertThat(miss.isCompletedExceptionally()).isTrue();
        assertThat(fixture.cache.getSize()).isZero();
    }

    @Test
    void cancelledReadRemovesItsPlaceholderAndALateReplyIsIgnored() {

        Fixture fixture = new Fixture(CachingMode.PLAIN, null);

        AsyncCommand<String, String, String> miss = get();
        CachingCommand<?, ?, ?> caching = fixture.writeMiss(miss);
        caching.prepareWrite(CachingMode.PLAIN);

        // a timeout or cancel issued by the caller completes the wrapped command directly
        miss.cancel(true);

        receive(caching, REPLY);

        assertThat(fixture.cache.getSize()).isZero();
    }

    @Test
    void rewriteAfterReconnectStartsANewCapture() {

        Fixture fixture = new Fixture(CachingMode.PLAIN, null);

        AsyncCommand<String, String, String> miss = get();
        CachingCommand<?, ?, ?> caching = fixture.writeMiss(miss);

        caching.prepareWrite(CachingMode.PLAIN);
        caching.onReplyBytes(Unpooled.wrappedBuffer(REPLY), 0, 3);

        // the connection is lost with the reply half read; the read is written again on the new connection
        caching.prepareWrite(CachingMode.PLAIN);
        receive(caching, REPLY);

        AsyncCommand<String, String, String> hit = get();
        fixture.writer.write(hit);

        assertThat(hit.join()).isEqualTo("v1");
    }

    @Test
    void halfReadReplyIsNotStoredWhenTheReadIsRewrittenOnAConnectionThatIgnoresTheCapability() {

        Fixture fixture = new Fixture(CachingMode.PLAIN, null);

        AsyncCommand<String, String, String> miss = get();
        CachingCommand<?, ?, ?> caching = fixture.writeMiss(miss);

        caching.prepareWrite(CachingMode.PLAIN);
        caching.onReplyBytes(Unpooled.wrappedBuffer(REPLY), 0, 3);

        // the connection is lost with the reply half read: the owning connection flushes the cache
        fixture.cache.flush();

        // the new connection is not armed, so its handler neither asks the command nor hands it reply bytes
        assertThat(new RedisStateMachine().decode(Unpooled.wrappedBuffer(REPLY), caching.getOutput())).isTrue();
        caching.complete();

        assertThat(miss.join()).isEqualTo("v1");
        assertThat(fixture.cache.getSize()).isZero();

        AsyncCommand<String, String, String> next = get();
        fixture.writer.write(next);

        assertThat(next.isDone()).isFalse();
    }

    /**
     * Simulate what {@link CommandHandler} does for one complete reply: decode it for the caller, keep its raw bytes, and
     * complete the command.
     */
    private static void receive(CachingCommand<?, ?, ?> caching, byte[] reply) {

        ByteBuf buffer = Unpooled.wrappedBuffer(reply);
        RedisStateMachine stateMachine = new RedisStateMachine();

        int start = buffer.readerIndex();
        assertThat(stateMachine.decode(buffer, caching.getOutput())).isTrue();
        caching.onReplyBytes(buffer, start, buffer.readerIndex() - start);
        caching.complete();
    }

    private static String encode(RedisCommand<?, ?, ?> command) {

        ByteBuf buffer = Unpooled.buffer();
        command.encode(buffer);
        return buffer.toString(StandardCharsets.US_ASCII);
    }

    private static AsyncCommand<String, String, String> get() {
        return new AsyncCommand<>(new Command<>(CommandType.GET, new ValueOutput<>(StringCodec.UTF8),
                new CommandArgs<>(StringCodec.UTF8).addKey("key")));
    }

    /**
     * A cache and its caching writer on top of a writer that only records what is handed down.
     */
    private class Fixture {

        final Cache<String> cache;

        final CachingChannelWriter writer;

        Fixture(CachingMode mode, CachingIntent intent) {

            ClientSideCachingOptions options = ClientSideCachingOptions.builder().enabled(true).mode(mode).intent(intent)
                    .build();

            AbstractCache<String> created = options.getCacheFactory().create(options, StringCodec.UTF8);

            this.writer = new CachingChannelWriter(new RecordingWriter(), created, options);
            this.cache = created;
        }

        CachingCommand<?, ?, ?> writeMiss(RedisCommand<String, String, String> command) {

            writer.write(command);

            RedisCommand<?, ?, ?> last = written.get(written.size() - 1);
            assertThat(last).isInstanceOf(CachingCommand.class);
            return (CachingCommand<?, ?, ?>) last;
        }

    }

    private class RecordingWriter implements RedisChannelWriter {

        @Override
        public <K, V, T> RedisCommand<K, V, T> write(RedisCommand<K, V, T> command) {
            written.add(command);
            return command;
        }

        @Override
        @SuppressWarnings("unchecked")
        public <K, V> Collection<RedisCommand<K, V, ?>> write(Collection<? extends RedisCommand<K, V, ?>> commands) {
            written.addAll(commands);
            return (Collection<RedisCommand<K, V, ?>>) commands;
        }

        @Override
        public void close() {
        }

        @Override
        public CompletableFuture<Void> closeAsync() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void setConnectionFacade(ConnectionFacade connection) {
        }

        @Override
        public void setAutoFlushCommands(boolean autoFlush) {
        }

        @Override
        public void flushCommands() {
        }

        @Override
        public ClientResources getClientResources() {
            return null;
        }

    }

}
