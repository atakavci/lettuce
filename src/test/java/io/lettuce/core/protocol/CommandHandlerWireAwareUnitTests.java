/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.protocol;

import static io.lettuce.TestTags.UNIT_TEST;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.net.Inet4Address;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Queue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.metrics.CommandLatencyCollector;
import io.lettuce.core.output.StatusOutput;
import io.lettuce.core.output.ValueOutput;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.tracing.Tracing;
import io.lettuce.test.ReflectionTestUtils;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelConfig;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.ChannelPromise;
import io.netty.channel.EventLoop;
import io.netty.util.Attribute;

/**
 * Unit tests for the {@link WireAware} capability as {@link CommandHandler} honors it. The commands used here know nothing
 * about client-side caching: the capability is generic.
 */
@Tag(UNIT_TEST)
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class CommandHandlerWireAwareUnitTests {

    @Mock
    private ChannelHandlerContext context;

    @Mock
    private Channel channel;

    @Mock
    private ChannelConfig config;

    @Mock
    private ChannelPipeline pipeline;

    @Mock
    private EventLoop eventLoop;

    @Mock
    private ClientResources clientResources;

    @Mock
    private Endpoint endpoint;

    @Mock
    private ChannelPromise promise;

    @Mock
    private CommandLatencyCollector latencyCollector;

    private CommandHandler sut;

    private Queue<RedisCommand<?, ?, ?>> stack;

    @BeforeEach
    void before() throws Exception {

        when(context.channel()).thenReturn(channel);
        when(context.alloc()).thenReturn(ByteBufAllocator.DEFAULT);
        when(channel.pipeline()).thenReturn(pipeline);
        when(channel.eventLoop()).thenReturn(eventLoop);
        when(channel.remoteAddress()).thenReturn(new InetSocketAddress(Inet4Address.getLocalHost(), 1234));
        when(channel.localAddress()).thenReturn(new InetSocketAddress(Inet4Address.getLocalHost(), 1234));
        when(channel.config()).thenReturn(config);
        when(promise.isVoid()).thenReturn(true);

        when(latencyCollector.isEnabled()).thenReturn(true);
        when(clientResources.commandLatencyRecorder()).thenReturn(latencyCollector);
        when(clientResources.tracing()).thenReturn(Tracing.disabled());
        when(endpoint.getPushListeners()).thenReturn(Collections.emptyList());

        useHandler(true);
    }

    @Test
    void writesTheWriteAheadCommandAndTheCommandTogether() throws Exception {

        Command<String, String, String> writeAhead = status();
        RecordingWireAware command = new RecordingWireAware(get(), writeAhead);

        sut.write(context, command, promise);

        List<RedisCommand<?, ?, ?>> written = writtenBatch();

        assertThat(written).hasSize(2);
        assertThat(written.get(0)).isInstanceOf(CommandHandler.WriteAhead.class);
        assertThat(CommandWrapper.unwrap(written.get(0))).isSameAs(writeAhead);
        assertThat(written.get(1)).isSameAs(command);

        // the write-ahead command sits ahead of its command on the stack and is not metered
        assertThat(stack).hasSize(2);
        assertThat(stack.peek()).isInstanceOf(CommandHandler.WriteAhead.class).isNotInstanceOf(WithLatency.class);
        assertThat(command.attempts).isEqualTo(1);
    }

    @Test
    void commandWithoutWriteAheadGoesAlone() throws Exception {

        RecordingWireAware command = new RecordingWireAware(get(), null);

        sut.write(context, command, promise);

        verify(context).write(command, promise);
        assertThat(stack).hasSize(1);
        assertThat(command.attempts).isEqualTo(1);
    }

    @Test
    void asksEveryCommandOfABatchAndKeepsTheOrder() throws Exception {

        Command<String, String, String> plain = get();
        Command<String, String, String> writeAhead = status();
        RecordingWireAware command = new RecordingWireAware(get(), writeAhead);

        sut.write(context, Arrays.asList(plain, command), promise);

        List<RedisCommand<?, ?, ?>> written = writtenBatch();

        assertThat(written).hasSize(3);
        assertThat(written.get(0)).isSameAs(plain);
        assertThat(CommandWrapper.unwrap(written.get(1))).isSameAs(writeAhead);
        assertThat(written.get(2)).isSameAs(command);
        assertThat(stack).hasSize(3);
    }

    @Test
    void writeAheadCommandIsNotRequeuedAndTheCommandIsAskedAgain() throws Exception {

        RecordingWireAware command = new RecordingWireAware(get(), status());

        sut.write(context, command, promise);

        // a lost connection drains the stack for a replay
        Collection<RedisCommand<?, ?, ?>> drained = sut.drainQueue();

        assertThat(drained).hasSize(1);
        assertThat(CommandWrapper.unwrap(drained.iterator().next(), WireAware.class)).isSameAs(command);

        sut.write(context, new ArrayList<>(drained), promise);

        assertThat(command.attempts).isEqualTo(2);
        assertThat(stack).hasSize(2);
    }

    @Test
    void handsOverTheRawBytesOfTheCommandsOwnReply() throws Exception {

        Command<String, String, String> writeAhead = status();
        RecordingWireAware command = new RecordingWireAware(get(), writeAhead);

        sut.write(context, command, promise);

        // reply to the write-ahead command, a push message, then the reply to the command itself
        sut.channelRead(context, bytes("+OK\r\n" + ">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n" + "$2\r\nv1\r\n"));

        assertThat(writeAhead.getOutput().get()).isEqualTo("OK");
        assertThat(command.getOutput().get()).isEqualTo("v1");
        assertThat(command.replyBytes()).isEqualTo("$2\r\nv1\r\n");
        assertThat(stack).isEmpty();
    }

    @Test
    void handsOverAReplyThatArrivesInSeveralSteps() throws Exception {

        RecordingWireAware command = new RecordingWireAware(get(), null);

        sut.write(context, command, promise);

        sut.channelRead(context, bytes("$2\r\nv"));

        assertThat(command.isDone()).isFalse();

        sut.channelRead(context, bytes("1\r\n"));

        assertThat(command.getOutput().get()).isEqualTo("v1");
        assertThat(command.replyBytes()).isEqualTo("$2\r\nv1\r\n");
        assertThat(command.steps).isGreaterThan(1);
    }

    @Test
    void capabilityIsIgnoredWhileTheGateIsOff() throws Exception {

        useHandler(false);

        RecordingWireAware command = new RecordingWireAware(get(), status());

        sut.write(context, command, promise);

        verify(context).write(command, promise);
        assertThat(stack).hasSize(1);

        sut.channelRead(context, bytes("$2\r\nv1\r\n"));

        assertThat(command.getOutput().get()).isEqualTo("v1");
        assertThat(command.attempts).isZero();
        assertThat(command.steps).isZero();
    }

    /**
     * Use a handler on an active channel that carries, or does not carry, {@link WireAware#ENABLED_KEY}.
     */
    @SuppressWarnings("unchecked")
    private void useHandler(boolean wireAwareCommands) throws Exception {

        Attribute<Boolean> enabled = mock(Attribute.class);
        when(enabled.get()).thenReturn(Boolean.TRUE);
        when(channel.hasAttr(WireAware.ENABLED_KEY)).thenReturn(wireAwareCommands);
        when(channel.attr(WireAware.ENABLED_KEY)).thenReturn(enabled);

        sut = new CommandHandler(ClientOptions.create(), clientResources, endpoint);
        sut.channelRegistered(context);
        sut.channelActive(context);
        stack = (Queue<RedisCommand<?, ?, ?>>) ReflectionTestUtils.getField(sut, "stack");
    }

    @SuppressWarnings("unchecked")
    private List<RedisCommand<?, ?, ?>> writtenBatch() {

        ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
        verify(context).write(captor.capture(), eq(promise));

        assertThat(captor.getValue()).isInstanceOf(Collection.class);
        return new ArrayList<>((Collection<RedisCommand<?, ?, ?>>) captor.getValue());
    }

    private static Command<String, String, String> get() {
        return new Command<>(CommandType.GET, new ValueOutput<>(StringCodec.UTF8),
                new CommandArgs<>(StringCodec.UTF8).addKey("key"));
    }

    private static Command<String, String, String> status() {
        return new Command<>(CommandType.PING, new StatusOutput<>(StringCodec.UTF8), null);
    }

    private static ByteBuf bytes(String content) {
        return Unpooled.copiedBuffer(content, StandardCharsets.US_ASCII);
    }

    /**
     * A wire-aware command that records what the handler asks and hands over.
     */
    static class RecordingWireAware extends CommandWrapper<String, String, String> implements WireAware {

        private final RedisCommand<?, ?, ?> writeAhead;

        private final ByteArrayOutputStream replyBytes = new ByteArrayOutputStream();

        int attempts;

        int steps;

        RecordingWireAware(RedisCommand<String, String, String> command, RedisCommand<?, ?, ?> writeAhead) {
            super(command);
            this.writeAhead = writeAhead;
        }

        @Override
        public RedisCommand<?, ?, ?> beforeWrite(Channel channel) {
            attempts++;
            return writeAhead;
        }

        @Override
        public void onReplyBytes(ByteBuf buffer, int index, int length) {

            byte[] bytes = new byte[length];
            buffer.getBytes(index, bytes);
            replyBytes.write(bytes, 0, length);
            steps++;
        }

        String replyBytes() {
            return new String(replyBytes.toByteArray(), StandardCharsets.US_ASCII);
        }

    }

}
