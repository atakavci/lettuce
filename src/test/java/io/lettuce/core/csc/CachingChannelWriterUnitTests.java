/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import static io.lettuce.TestTags.UNIT_TEST;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.lettuce.core.RedisChannelWriter;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.output.StatusOutput;
import io.lettuce.core.output.ValueOutput;
import io.lettuce.core.protocol.AsyncCommand;
import io.lettuce.core.protocol.Command;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.CommandKeyword;
import io.lettuce.core.protocol.CommandType;
import io.lettuce.core.protocol.ConnectionFacade;
import io.lettuce.core.protocol.RedisCommand;
import io.lettuce.core.protocol.TransactionalCommand;
import io.lettuce.core.resource.ClientResources;

/**
 * Unit tests for the decision {@link CachingChannelWriter} takes at dispatch: the table of mode and intent, and the commands
 * the cache does not handle.
 */
@Tag(UNIT_TEST)
class CachingChannelWriterUnitTests {

    private static final CachingIntent CACHE = (command, subcommand, keys) -> true;

    private static final CachingIntent DO_NOT_CACHE = (command, subcommand, keys) -> false;

    private final RecordingWriter delegate = new RecordingWriter();

    @Test
    void plainCachesByDefault() {

        assertLookupAndStore(write(CachingMode.PLAIN, null, get()), CachingPrefix.NONE);
        assertLookupAndStore(write(CachingMode.PLAIN, CACHE, get()), CachingPrefix.NONE);
    }

    @Test
    void plainIntentExcludesRead() {
        assertNotWrapped(write(CachingMode.PLAIN, DO_NOT_CACHE, get()));
    }

    @Test
    void optInCachesOnlyWithIntentBehindCachingYes() {

        assertNotWrapped(write(CachingMode.OPTIN, null, get()));
        assertNotWrapped(write(CachingMode.OPTIN, DO_NOT_CACHE, get()));
        assertLookupAndStore(write(CachingMode.OPTIN, CACHE, get()), CachingPrefix.YES);
    }

    @Test
    void optOutCachesByDefaultAndExcludesBehindCachingNo() {

        assertLookupAndStore(write(CachingMode.OPTOUT, null, get()), CachingPrefix.NONE);
        assertLookupAndStore(write(CachingMode.OPTOUT, CACHE, get()), CachingPrefix.NONE);

        RedisCommand<String, String, ?> written = write(CachingMode.OPTOUT, DO_NOT_CACHE, get());

        assertThat(written).isInstanceOf(CachingCommand.class);

        CachingDecision decision = ((CachingCommand<String, String, ?>) written).getDecision();

        assertThat(decision.getType()).isEqualTo(CachingDecision.Type.SERVER_ONLY);
        assertThat(decision.getPrefix()).isEqualTo(CachingPrefix.NO);
        assertThat(decision.isStorable()).isFalse();
    }

    @Test
    void eligibilityWinsOverIntent() {

        AsyncCommand<String, String, String> set = new AsyncCommand<>(new Command<>(CommandType.SET,
                new StatusOutput<>(StringCodec.UTF8), new CommandArgs<>(StringCodec.UTF8).addKey("key").addValue("value")));

        assertNotWrapped(write(CachingMode.PLAIN, CACHE, set));
        assertNotWrapped(write(CachingMode.OPTIN, CACHE, set));
    }

    @Test
    void intentSeesCommandAndKeys() {

        List<Object> seen = new ArrayList<>();

        write(CachingMode.PLAIN, (command, subcommand, keys) -> {
            seen.add(command);
            seen.add(subcommand);
            seen.addAll(keys);
            return true;
        }, get());

        assertThat(seen).containsExactly(CommandType.GET, null, "key");
    }

    @Test
    void intentReadsKeysInTheKeyTypeOfTheConnection() {

        CachingIntent userKeys = (command, subcommand, keys) -> ((String) keys.get(0)).startsWith("user:");

        assertLookupAndStore(write(CachingMode.OPTIN, userKeys, get("user:1")), CachingPrefix.YES);
        assertNotWrapped(write(CachingMode.OPTIN, userKeys, get("order:1")));
    }

    @Test
    void intentCannotModifyTheKeys() {

        CachingIntent clearing = (command, subcommand, keys) -> {
            keys.clear();
            return true;
        };

        CachingChannelWriter writer = writer(CachingMode.PLAIN, clearing);

        assertThatThrownBy(() -> writer.write(get())).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void intentCastingToAnotherKeyTypeFailsOnAConnectionWithByteArrayKeys() {

        CachingIntent stringKeys = (command, subcommand, keys) -> ((String) keys.get(0)).startsWith("user:");
        CachingIntent anyKeys = (command, subcommand, keys) -> keys.size() == 1;

        // the options know no codec, so an intent that casts to String can be asked for byte[] keys
        CachingChannelWriter casting = writer(CachingMode.PLAIN, stringKeys);

        assertThatThrownBy(() -> casting.write(getWithByteArrayKey())).isInstanceOf(ClassCastException.class);
        assertThat(delegate.written).isEmpty();

        // an intent that does not depend on the key type works for every connection
        writer(CachingMode.PLAIN, anyKeys).write(getWithByteArrayKey());

        assertThat(delegate.last()).isInstanceOf(CachingCommand.class);
    }

    @Test
    void intentIsNotAskedForIneligibleOrKeylessCommands() {

        List<Object> seen = new ArrayList<>();
        CachingIntent recording = (command, subcommand, keys) -> seen.add(command);

        AsyncCommand<String, String, String> set = new AsyncCommand<>(new Command<>(CommandType.SET,
                new StatusOutput<>(StringCodec.UTF8), new CommandArgs<>(StringCodec.UTF8).addKey("key").addValue("value")));
        AsyncCommand<String, String, String> keyless = new AsyncCommand<>(
                new Command<>(CommandType.GET, new ValueOutput<>(StringCodec.UTF8), new CommandArgs<>(StringCodec.UTF8)));

        write(CachingMode.PLAIN, recording, set);
        write(CachingMode.PLAIN, recording, keyless);

        assertThat(seen).isEmpty();
    }

    @Test
    void commandInsideMultiIsNotHandled() {

        TransactionalCommand<String, String, String> queued = new TransactionalCommand<>(get());

        assertNotWrapped(write(CachingMode.PLAIN, null, queued));
    }

    @Test
    void manualPipelineIsNotHandled() {

        CachingChannelWriter writer = writer(CachingMode.PLAIN, null);
        writer.setAutoFlushCommands(false);

        writer.write(get());

        assertNotWrapped(delegate.last());
    }

    @Test
    void batchIsWrittenAsIs() {

        CachingChannelWriter writer = writer(CachingMode.PLAIN, null);
        List<RedisCommand<String, String, ?>> batch = new ArrayList<>();
        batch.add(get());
        batch.add(get());

        writer.write(batch);

        assertThat(delegate.written).hasSize(2).noneMatch(CachingCommand.class::isInstance);
    }

    @Test
    void readIsNotLookedUpWhileADatabaseSwitchIsInFlight() {

        CachingChannelWriter writer = writer(CachingMode.PLAIN, null);

        AsyncCommand<String, String, String> select = new AsyncCommand<>(new Command<>(CommandType.SELECT,
                new StatusOutput<>(StringCodec.UTF8), new CommandArgs<>(StringCodec.UTF8).add(1)));

        writer.write(select);
        writer.write(get());

        assertNotWrapped(delegate.last());

        select.getOutput().set(StringCodec.UTF8.encodeValue("OK"));
        select.complete();

        writer.write(get());

        assertLookupAndStore(delegate.last(), CachingPrefix.NONE);
    }

    @Test
    void applicationIssuedClientTrackingAndCachingFail() {

        CachingChannelWriter writer = writer(CachingMode.PLAIN, null);

        AsyncCommand<String, String, String> tracking = client(CommandKeyword.TRACKING, CommandKeyword.ON);
        AsyncCommand<String, String, String> caching = client(CommandKeyword.CACHING, CommandKeyword.YES);
        AsyncCommand<String, String, String> trackingInfo = client(CommandKeyword.TRACKINGINFO);

        writer.write(tracking);
        writer.write(caching);
        writer.write(trackingInfo);

        assertThat(tracking.isCompletedExceptionally()).isTrue();
        assertThat(caching.isCompletedExceptionally()).isTrue();
        assertThat(delegate.written).hasSize(1);
        assertThat(delegate.last()).isSameAs(trackingInfo);
    }

    private RedisCommand<String, String, ?> write(CachingMode mode, CachingIntent intent,
            RedisCommand<String, String, String> command) {

        writer(mode, intent).write(command);
        return delegate.last();
    }

    private CachingChannelWriter writer(CachingMode mode, CachingIntent intent) {

        ClientSideCachingOptions options = ClientSideCachingOptions.builder().enabled(true).mode(mode).intent(intent).build();
        return new CachingChannelWriter(delegate, options.getCacheFactory().create(options, StringCodec.UTF8), options);
    }

    private static AsyncCommand<String, String, String> get() {
        return get("key");
    }

    private static AsyncCommand<String, String, String> get(String key) {
        return new AsyncCommand<>(new Command<>(CommandType.GET, new ValueOutput<>(StringCodec.UTF8),
                new CommandArgs<>(StringCodec.UTF8).addKey(key)));
    }

    private static AsyncCommand<byte[], byte[], byte[]> getWithByteArrayKey() {
        return new AsyncCommand<>(new Command<>(CommandType.GET, new ValueOutput<>(ByteArrayCodec.INSTANCE),
                new CommandArgs<>(ByteArrayCodec.INSTANCE).addKey("user:1".getBytes(StandardCharsets.UTF_8))));
    }

    private static AsyncCommand<String, String, String> client(CommandKeyword... keywords) {

        CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8);
        for (CommandKeyword keyword : keywords) {
            args.add(keyword);
        }

        return new AsyncCommand<>(new Command<>(CommandType.CLIENT, new StatusOutput<>(StringCodec.UTF8), args));
    }

    private static void assertLookupAndStore(RedisCommand<String, String, ?> written, CachingPrefix prefix) {

        assertThat(written).isInstanceOf(CachingCommand.class);

        CachingDecision decision = ((CachingCommand<String, String, ?>) written).getDecision();

        assertThat(decision.getType()).isEqualTo(CachingDecision.Type.LOOKUP_AND_STORE);
        assertThat(decision.getPrefix()).isEqualTo(prefix);
        assertThat(decision.isStorable()).isTrue();
    }

    private static void assertNotWrapped(RedisCommand<String, String, ?> written) {
        assertThat(written).isNotNull().isNotInstanceOf(CachingCommand.class);
    }

    /**
     * Writer that records what the caching writer hands down.
     */
    static class RecordingWriter implements RedisChannelWriter {

        final List<RedisCommand<String, String, ?>> written = new ArrayList<>();

        RedisCommand<String, String, ?> last() {
            return written.isEmpty() ? null : written.get(written.size() - 1);
        }

        @Override
        @SuppressWarnings("unchecked")
        public <K, V, T> RedisCommand<K, V, T> write(RedisCommand<K, V, T> command) {
            written.add((RedisCommand<String, String, ?>) command);
            return command;
        }

        @Override
        @SuppressWarnings("unchecked")
        public <K, V> Collection<RedisCommand<K, V, ?>> write(Collection<? extends RedisCommand<K, V, ?>> commands) {

            for (RedisCommand<K, V, ?> command : commands) {
                written.add((RedisCommand<String, String, ?>) command);
            }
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
