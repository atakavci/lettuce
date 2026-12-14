/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc.extensibility;

import static io.lettuce.TestTags.UNIT_TEST;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.lettuce.core.RedisChannelWriter;
import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.RedisException;
import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.csc.AbstractCache;
import io.lettuce.core.csc.Cache;
import io.lettuce.core.csc.CacheEntry;
import io.lettuce.core.csc.CacheFactory;
import io.lettuce.core.csc.CacheKey;
import io.lettuce.core.csc.CacheStorage;
import io.lettuce.core.csc.CachingChannelWriter;
import io.lettuce.core.csc.CachingMode;
import io.lettuce.core.csc.ClientSideCachingOptions;
import io.lettuce.core.csc.EvictionPolicy;
import io.lettuce.core.output.ValueOutput;
import io.lettuce.core.protocol.AsyncCommand;
import io.lettuce.core.protocol.Command;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.CommandArgsAccessor;
import io.lettuce.core.protocol.CommandType;
import io.lettuce.core.protocol.ConnectionFacade;
import io.lettuce.core.protocol.ProtocolVersion;
import io.lettuce.core.protocol.RedisCommand;
import io.lettuce.core.protocol.RedisStateMachine;
import io.lettuce.core.protocol.WireAware;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.test.ReflectionTestUtils;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;

/**
 * Unit tests for {@link ExpiringCache}, the example of a cache an application supplies, and for what goes wrong in caches an
 * application could write just as easily.
 * <p>
 * An application cannot create a {@link CacheKey}, so a cache of its own cannot be tested on its own. These tests drive it the
 * way a connection does: reads go through a {@link CachingChannelWriter}, a {@link FakeServer} stands for the connection below
 * it, an {@code invalidate} push is {@link Cache#deleteByEncodedRedisKey(ByteBuffer)} and a lost connection is
 * {@link Cache#flush()}.
 * <p>
 * The tests of the second half pin what the client does today with a cache that is not careful. They are findings, not
 * requirements: a test that fails after a change of {@link AbstractCache} may well show an improvement.
 */
@Tag(UNIT_TEST)
class ExpiringCacheUnitTests {

    // "$10\r\n" + ten bytes + "\r\n"
    private static final int TEN_CHAR_REPLY_BYTES = 17;

    private static final String TEN_CHARS = "aaaaaaaaaa";

    private final FakeServer server = new FakeServer();

    private final AtomicLong clock = new AtomicLong(1_000);

    private final List<String> removed = new ArrayList<>();

    private Cache<String> cache;

    private ExpiringCache.Factory factory;

    private CachingChannelWriter writer;

    // ---------------------------------------------------------------------------------------------------------------------
    // the example cache: what an application can change
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    void repeatedReadIsAnsweredByTheCacheOfTheApplication() {

        connectExpiring(settings(), 100);
        server.data.put("k", "v1");

        assertThat(read("k")).isEqualTo("v1");
        assertThat(read("k")).isEqualTo("v1");

        // the built-in cache, on the storage and with the policy of the application
        assertThat(cache).isNotInstanceOf(StoringCache.class);
        assertThat(cache.getEvictionPolicy().getName()).isEqualTo("OLDEST_FIRST");
        assertThat(server.reads).isEqualTo(1);
        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(cache.getStats().getHits()).isEqualTo(1);
        assertThat(cache.getStats().getMisses()).isEqualTo(1);
    }

    @Test
    void invalidationDropsTheReply() {

        connectExpiring(settings(), 100);
        server.data.put("k", "v1");
        read("k");

        assertThat(change("k", "v2")).isTrue();

        assertThat(cache.getSize()).isZero();
        assertThat(read("k")).isEqualTo("v2");
        assertThat(server.reads).isEqualTo(2);
        assertThat(removed).containsExactly("GET k");
    }

    @Test
    void replyExpiresAfterItsTimeToLive() {

        connectExpiring(settings().timeToLiveMillis(500), 100);
        server.data.put("k", "v1");
        read("k");

        clock.addAndGet(499);
        assertThat(read("k")).isEqualTo("v1");
        assertThat(server.reads).isEqualTo(1);

        clock.addAndGet(1);
        assertThat(read("k")).isEqualTo("v1");

        assertThat(server.reads).isEqualTo(2);
        assertThat(expiring().getExpired()).isEqualTo(1);
        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(knownRequests(cache)).isEqualTo(1);
    }

    @Test
    void repliesAreBoundedByTheirBytes() {

        connectExpiring(settings().maxBytes(2 * TEN_CHAR_REPLY_BYTES), 100);
        server.data.put("k1", TEN_CHARS);
        server.data.put("k2", TEN_CHARS);
        server.data.put("k3", TEN_CHARS);

        read("k1");
        read("k2");
        read("k3");

        assertThat(expiring().getBytes()).isEqualTo(2 * TEN_CHAR_REPLY_BYTES);
        assertThat(cache.getSize()).isEqualTo(2);
        assertThat(cache.getStats().getEvictions()).isEqualTo(1);
        assertThat(removed).containsExactly("GET k1");
        assertThat(knownRequests(cache)).isEqualTo(2);
        assertThat(indexedRedisKeys(cache)).isEqualTo(2);
    }

    @Test
    void replyAboveTheSizeLimitIsNotKept() {

        connectExpiring(settings().maxReplyBytes(TEN_CHAR_REPLY_BYTES - 1), 100);
        server.data.put("k", TEN_CHARS);

        assertThat(read("k")).isEqualTo(TEN_CHARS);
        assertThat(read("k")).isEqualTo(TEN_CHARS);

        assertThat(server.reads).isEqualTo(2);
        assertThat(expiring().getRefused()).isEqualTo(2);
        assertThat(cache.getSize()).isZero();
        assertThat(knownRequests(cache)).isZero();
        assertThat(indexedRedisKeys(cache)).isZero();
    }

    @Test
    void removalListenerOfTheStorageSeesEveryReplyThatLeaves() {

        connectExpiring(settings().timeToLiveMillis(500), 2);
        server.data.put("invalidated", "v");
        server.data.put("evicted", "v");
        server.data.put("expired", "v");
        server.data.put("flushed", "v");

        read("invalidated");
        change("invalidated", "v2");

        read("evicted");
        read("expired");
        clock.addAndGet(400);
        // the third reply of a cache for two
        read("flushed");

        clock.addAndGet(400);
        // past its time to live: dropped, read from the server and stored again
        read("expired");

        // the storage is the one place every removal passes; it is not told why a reply leaves
        assertThat(removed).containsExactly("GET invalidated", "GET evicted", "GET expired");

        cache.flush();

        assertThat(removed).containsExactlyInAnyOrder("GET invalidated", "GET evicted", "GET expired", "GET flushed",
                "GET expired");
        assertThat(expiring().getBytes()).isZero();
    }

    @Test
    void sweepDropsExpiredRepliesThatAreNotReadAgain() {

        connectExpiring(settings().timeToLiveMillis(500), 100);
        server.data.put("k1", "v");
        server.data.put("k2", "v");
        read("k1");
        read("k2");

        clock.addAndGet(500);

        // nothing asked for them since: still counted
        assertThat(cache.getSize()).isEqualTo(2);

        assertThat(expiring().expire()).isEqualTo(2);

        assertThat(cache.getSize()).isZero();
        assertThat(knownRequests(cache)).isZero();
        assertThat(indexedRedisKeys(cache)).isZero();
    }

    @Test
    void keyTellsTheCommandAndTheRedisKeysOnly() {

        List<CacheKey> keys = new ArrayList<>();

        connectExpiring(settings().removalListener((key, replyBytes) -> keys.add(key)), 100);
        server.data.put("k", "v1");
        read("k");
        cache.flush();

        CacheKey key = keys.get(0);

        // no arguments, no database index, no size and no way to build a key from its parts
        assertThat(key.getCommand()).isEqualTo("GET");
        assertThat(key.getRedisKeys()).hasSize(1);
        assertThat(decode(key.getRedisKeys().get(0))).isEqualTo("k");
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // findings: what the example cache cannot avoid
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    void expiredReplyDroppedOutsideALookupLeavesTheRequestBehind() {

        connectExpiring(settings().timeToLiveMillis(500), 100);
        server.data.put("k", "v1");
        read("k");

        CacheKey key = firstKnownRequest(cache);
        clock.addAndGet(500);

        // every path but get() that makes the storage notice the expiry: hasCacheKey(), an entry the application holds
        assertThat(cache.hasCacheKey(key)).isFalse();

        assertThat(cache.getSize()).isZero();
        assertThat(expiring().expire()).isZero();

        // the cache still knows the request, indexes it and has the policy track it, until it is read or invalidated
        assertThat(knownRequests(cache)).isEqualTo(1);
        assertThat(indexedRedisKeys(cache)).isEqualTo(1);
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // findings: caches an application could write just as easily
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    void entryThatExpiresOnItsOwnLeavesItsReplyInTheStorageAndServesItAgain() {

        ProbeStorage storage = new ProbeStorage();
        connect(EntryExpiringCache.factory(storage, clock::get, 500), 100);
        server.data.put("k", "v1");
        read("k");

        CacheKey key = storage.replies.keySet().iterator().next();
        clock.addAndGet(500);

        // a lookup after the expiry; it stands for the lookup of a read
        assertThat(cache.get(key)).isNull();

        // the cache forgot the request, the storage did not: the reply is counted, and no lookup finds it
        assertThat(knownRequests(cache)).isZero();
        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(cache.hasCacheKey(key)).isFalse();

        // so an invalidation that arrives before the next read reserves the request finds nothing to drop
        assertThat(change("k", "v2")).isFalse();

        // the next read builds a new entry, which is valid at once: the old reply is still in the storage
        server.hold = true;
        AsyncCommand<String, String, String> inFlight = dispatch("k");
        AsyncCommand<String, String, String> concurrent = dispatch("k");

        assertThat(concurrent).isDone();
        assertThat(concurrent.join()).isEqualTo("v1");
        assertThat(server.data.get("k")).isEqualTo("v2");

        // and if the read in flight fails, the stale reply stays for another time to live
        inFlight.completeExceptionally(new RedisCommandTimeoutException());
        server.hold = false;

        assertThat(read("k")).isEqualTo("v1");
        assertThat(server.reads).isEqualTo(2);
    }

    @Test
    void storageThatDropsRepliesOnItsOwnLeavesTheRequestsBehind() {

        ProbeStorage storage = new ProbeStorage();
        // stands for a storage with a bound or a time to live of its own, such as a caching library
        storage.keepAtMost = 1;

        connect(CacheFactory.builtin(() -> storage), 3);

        for (int i = 1; i <= 5; i++) {
            server.data.put("k" + i, "v");
            read("k" + i);
        }

        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(cache.getMaxSize()).isEqualTo(3);

        // as many as the maximum: the policy evicts requests the storage dropped already; the cache forgets them, and does not
        // count an eviction for a reply that was gone
        assertThat(knownRequests(cache)).isEqualTo(3);
        assertThat(indexedRedisKeys(cache)).isEqualTo(3);
        assertThat(cache.getStats().getEvictions()).isZero();
    }

    @Test
    void builtInEntryAsksTheStorageTwiceForEveryHit() {

        ProbeStorage storage = new ProbeStorage();
        connect(CacheFactory.builtin(() -> storage), 100);
        server.data.put("k", "v1");
        read("k");

        int before = storage.gets;
        read("k");

        // once to find out whether the entry is valid, once for the reply: two copies for a storage that keeps no byte[]
        assertThat(storage.gets - before).isEqualTo(2);
    }

    @Test
    void storageThatFailsOnALookupFailsTheDispatch() {

        ProbeStorage storage = new ProbeStorage();
        connect(CacheFactory.builtin(() -> storage), 100);
        server.data.put("k", "v1");
        read("k");

        storage.failGet = true;
        AsyncCommand<String, String, String> command = get("k");

        // thrown at the caller of the command API; the command is neither sent nor completed
        assertThatThrownBy(() -> writer.write(command)).isInstanceOf(IllegalStateException.class);
        assertThat(command).isNotDone();
        assertThat(server.reads).isEqualTo(1);
    }

    @Test
    void storageThatFailsOnAnInvalidationKeepsServingTheStaleReply() {

        ProbeStorage storage = new ProbeStorage();
        connect(CacheFactory.builtin(() -> storage), 100);
        server.data.put("k", "v1");
        read("k");

        storage.failRemove = true;

        // the connection logs what a push listener throws and goes on
        assertThatThrownBy(() -> change("k", "v2")).isInstanceOf(IllegalStateException.class);

        storage.failRemove = false;

        assertThat(read("k")).isEqualTo("v1");
        assertThat(server.data.get("k")).isEqualTo("v2");
        assertThat(server.reads).isEqualTo(1);
    }

    @Test
    void storageThatFailsOnAStoreStillLetsTheReadComplete() {

        ProbeStorage storage = new ProbeStorage();
        connect(CacheFactory.builtin(() -> storage), 100);
        server.data.put("k", "v1");
        storage.failPut = true;

        assertThat(read("k")).isEqualTo("v1");

        // the request stays behind without a reply until the next lookup
        assertThat(cache.getSize()).isZero();
        assertThat(knownRequests(cache)).isEqualTo(1);

        assertThat(read("k")).isEqualTo("v1");
        assertThat(server.reads).isEqualTo(2);
    }

    @Test
    void replyTheStorageDamagedFailsTheReadInsteadOfAskingTheServer() {

        ProbeStorage storage = new ProbeStorage();
        connect(CacheFactory.builtin(() -> storage), 100);
        server.data.put("k", "v1");
        read("k");

        storage.truncate = true;
        AsyncCommand<String, String, String> command = dispatch("k");

        assertThat(command).isCompletedExceptionally();
        assertThatThrownBy(command::join).isInstanceOf(CompletionException.class).hasCauseInstanceOf(RedisException.class)
                .hasMessageContaining("Cannot replay the cached reply");
        assertThat(server.reads).isEqualTo(1);

        // the reply was dropped, so the read after it is sent
        storage.truncate = false;
        assertThat(read("k")).isEqualTo("v1");
        assertThat(server.reads).isEqualTo(2);
    }

    @Test
    void evictionPolicyIsCreatedBeforeTheSubclassIsInitialized() {

        AtomicInteger maxSizeSeenByThePolicy = new AtomicInteger(-1);

        ClientSideCachingOptions options = ClientSideCachingOptions.builder().enabled(true).evictionPolicySupplier(created -> {
            // what a policy does that sizes its bookkeeping up front
            maxSizeSeenByThePolicy.set(created.getMaxSize());
            return EvictionPolicy.lru().apply(created);
        }).build();

        OwnLimitCache<String> limited = new OwnLimitCache<>(StringCodec.UTF8, options, new ProbeStorage(), 5);

        assertThat(limited.getMaxSize()).isEqualTo(5);
        assertThat(maxSizeSeenByThePolicy.get()).isZero();
    }

    @Test
    void overridesRunWithoutTheLockOfTheCacheExceptSetAndTheDeleteOfEveryReplyThatIsDropped() {

        ProbeStorage storage = new ProbeStorage();
        List<String> calls = new ArrayList<>();
        connect(RecordingCache.factory(storage, calls), 1);
        server.data.put("k1", "v");
        server.data.put("k2", "v");

        read("k1");
        // evicts k1
        read("k2");

        assertThat(cache.getStats().getEvictions()).isEqualTo(1);
        // the eviction of k1 passes delete, as every single reply does that leaves the cache
        assertThat(calls).containsExactly("get without the lock", "set under the lock", "get without the lock",
                "set under the lock", "delete under the lock");

        calls.clear();
        CacheKey key = storage.replies.keySet().iterator().next();

        change("k2", "v2");
        cache.flush();
        // as an application would call it
        cache.set(key, storage.lastReply);

        // a flush does not pass delete
        assertThat(calls).containsExactly("deleteByEncodedRedisKey without the lock", "delete under the lock",
                "flush without the lock", "set without the lock");
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // the connection, as far as the cache can tell
    // ---------------------------------------------------------------------------------------------------------------------

    private ExpiringCache.Settings settings() {

        return new ExpiringCache.Settings().clock(clock::get)
                .removalListener((key, replyBytes) -> removed.add(key.getCommand() + " " + decode(key.getRedisKeys().get(0))));
    }

    private void connectExpiring(ExpiringCache.Settings settings, int maxEntries) {

        this.factory = ExpiringCache.factory(settings);
        connect(factory, maxEntries);
    }

    /**
     * @return what the factory of the example knows of the cache of the connection.
     */
    private ExpiringCache expiring() {
        return factory.of(cache);
    }

    /**
     * Create the cache and the caching writer the way {@code RedisClient} does for a connection.
     */
    private void connect(CacheFactory factory, int maxEntries) {

        ClientSideCachingOptions options = ClientSideCachingOptions.builder().enabled(true).maxEntries(maxEntries)
                .cacheFactory(factory).build();

        AbstractCache<String> created = options.getCacheFactory().create(options, StringCodec.UTF8);

        this.cache = created;
        this.writer = new CachingChannelWriter(server, created, options);
    }

    private String read(String key) {

        AsyncCommand<String, String, String> command = dispatch(key);

        if (!command.isDone()) {
            throw new IllegalStateException("No reply for " + key);
        }

        return command.join();
    }

    private AsyncCommand<String, String, String> dispatch(String key) {

        AsyncCommand<String, String, String> command = get(key);
        writer.write(command);
        return command;
    }

    private static AsyncCommand<String, String, String> get(String key) {
        return new AsyncCommand<>(new Command<>(CommandType.GET, new ValueOutput<>(StringCodec.UTF8),
                new CommandArgs<>(StringCodec.UTF8).addKey(key)));
    }

    /**
     * Change a key on the server, which answers with an {@code invalidate} push for it.
     *
     * @return {@code true} if the push dropped a reply.
     */
    private boolean change(String key, String value) {

        server.data.put(key, value);
        return cache.deleteByEncodedRedisKey(ByteBuffer.wrap(key.getBytes(StandardCharsets.UTF_8)));
    }

    private static String decode(ByteBuffer buffer) {
        return StandardCharsets.UTF_8.decode(buffer).toString();
    }

    /**
     * @return the number of requests the cache knows; not available to an application.
     */
    private static int knownRequests(Cache<?> cache) {

        Map<CacheKey, CacheEntry> entries = ReflectionTestUtils.getField(cache, AbstractCache.class, "entries");
        return entries.size();
    }

    private static CacheKey firstKnownRequest(Cache<?> cache) {

        Map<CacheKey, CacheEntry> entries = ReflectionTestUtils.getField(cache, AbstractCache.class, "entries");
        return entries.keySet().iterator().next();
    }

    /**
     * @return the number of Redis keys the cache indexes requests by; not available to an application.
     */
    private static int indexedRedisKeys(Cache<?> cache) {

        Map<ByteBuffer, ?> index = ReflectionTestUtils.getField(cache, AbstractCache.class, "redisKeyIndex");
        return index.size();
    }

    /**
     * Stands for the connection below the caching writer and for the server: it answers every {@code GET} it is handed, the way
     * the command handler does on a connection with tracking armed.
     */
    static class FakeServer implements RedisChannelWriter {

        final Map<String, String> data = new HashMap<>();

        private final EmbeddedChannel channel = new EmbeddedChannel();

        int reads;

        boolean hold;

        FakeServer() {
            channel.attr(CachingMode.ARMED_MODE_KEY).set(CachingMode.PLAIN);
        }

        @Override
        public <K, V, T> RedisCommand<K, V, T> write(RedisCommand<K, V, T> command) {

            reads++;

            if (command instanceof WireAware) {
                ((WireAware) command).beforeWrite(channel);
            }

            // a command that is held stays in flight: it is never answered
            if (!hold) {
                reply(command);
            }

            return command;
        }

        private void reply(RedisCommand<?, ?, ?> command) {

            Object key = CommandArgsAccessor.getKeys(command.getArgs()).get(0);
            String value = data.get(key);
            String resp = value == null ? "$-1\r\n"
                    : "$" + value.getBytes(StandardCharsets.UTF_8).length + "\r\n" + value + "\r\n";

            ByteBuf buffer = Unpooled.wrappedBuffer(resp.getBytes(StandardCharsets.UTF_8));

            try {
                if (command instanceof WireAware) {
                    ((WireAware) command).onReplyBytes(buffer, 0, buffer.readableBytes());
                }

                RedisStateMachine stateMachine = new RedisStateMachine();
                stateMachine.setProtocolVersion(ProtocolVersion.RESP3);
                stateMachine.decode(buffer, command.getOutput());
                command.complete();
            } finally {
                buffer.release();
            }
        }

        @Override
        public <K, V> Collection<RedisCommand<K, V, ?>> write(Collection<? extends RedisCommand<K, V, ?>> commands) {
            throw new UnsupportedOperationException();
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

    /**
     * A storage on the heap that can be told to misbehave.
     */
    static class ProbeStorage implements CacheStorage {

        final Map<CacheKey, byte[]> replies = new ConcurrentHashMap<>();

        private final Deque<CacheKey> order = new ArrayDeque<>();

        int gets;

        int keepAtMost = Integer.MAX_VALUE;

        boolean failGet;

        boolean failPut;

        boolean failRemove;

        boolean truncate;

        byte[] lastReply;

        @Override
        public byte[] get(CacheKey key) {

            gets++;

            if (failGet) {
                throw new IllegalStateException("get failed");
            }

            byte[] reply = replies.get(key);

            if (reply != null && truncate) {
                return Arrays.copyOf(reply, reply.length - 1);
            }

            return reply;
        }

        @Override
        public void put(CacheKey key, byte[] reply) {

            if (failPut) {
                throw new IllegalStateException("put failed");
            }

            if (replies.put(key, reply) == null) {
                order.add(key);
            }

            lastReply = reply;

            while (replies.size() > keepAtMost) {
                replies.remove(order.poll());
            }
        }

        @Override
        public boolean remove(CacheKey key) {

            if (failRemove) {
                throw new IllegalStateException("remove failed");
            }

            order.remove(key);
            return replies.remove(key) != null;
        }

        @Override
        public void clear() {
            order.clear();
            replies.clear();
        }

        @Override
        public int size() {
            return replies.size();
        }

    }

    /**
     * A cache on a storage as an application writes it that extends {@link AbstractCache}: the built-in cache is not public. It
     * keeps the replies itself.
     */
    static class StoringCache<K> extends AbstractCache<K> {

        final CacheStorage storage;

        StoringCache(RedisCodec<K, ?> codec, ClientSideCachingOptions options, CacheStorage storage) {

            super(codec, options.getMaxEntries(), options.getEvictionPolicySupplier());

            this.storage = storage;
        }

        @Override
        public int flush() {

            int flushed = super.flush();

            storage.clear();

            return flushed;
        }

        @Override
        public int getSize() {
            return storage.size();
        }

        @Override
        protected Entry buildEntry(CacheKey key) {
            return new StoredEntry(key, storage);
        }

        /**
         * An entry that keeps its reply in the storage, like the one of the built-in cache, which is not public either.
         */
        static class StoredEntry extends Entry {

            private final CacheStorage storage;

            StoredEntry(CacheKey key, CacheStorage storage) {

                super(key);

                this.storage = storage;
            }

            @Override
            public byte[] getReply() {
                return storage.get(getKey());
            }

            @Override
            protected void store(byte[] reply) {
                storage.put(getKey(), reply);
            }

            @Override
            protected void remove() {
                storage.remove(getKey());
            }

        }

    }

    /**
     * A cache whose entries expire by a clock of their own, counted from the time the entry was built. The storage is not told.
     */
    static class EntryExpiringCache<K> extends StoringCache<K> {

        private final LongSupplier clock;

        private final long timeToLiveMillis;

        EntryExpiringCache(RedisCodec<K, ?> codec, ClientSideCachingOptions options, CacheStorage storage, LongSupplier clock,
                long timeToLiveMillis) {

            super(codec, options, storage);

            this.clock = clock;
            this.timeToLiveMillis = timeToLiveMillis;
        }

        static CacheFactory factory(CacheStorage storage, LongSupplier clock, long timeToLiveMillis) {

            return new CacheFactory() {

                @Override
                public <K> AbstractCache<K> create(ClientSideCachingOptions options, RedisCodec<K, ?> codec) {
                    return new EntryExpiringCache<>(codec, options, storage, clock, timeToLiveMillis);
                }

            };
        }

        @Override
        protected Entry buildEntry(CacheKey key) {

            long expiresAt = clock.getAsLong() + timeToLiveMillis;

            return new StoredEntry(key, storage) {

                @Override
                public byte[] getReply() {
                    return clock.getAsLong() < expiresAt ? super.getReply() : null;
                }

            };
        }

    }

    /**
     * A cache that reports a maximum of its own, kept in a field of its own.
     */
    static class OwnLimitCache<K> extends StoringCache<K> {

        private final int limit;

        OwnLimitCache(RedisCodec<K, ?> codec, ClientSideCachingOptions options, CacheStorage storage, int limit) {

            super(codec, options, storage);

            this.limit = limit;
        }

        @Override
        public int getMaxSize() {
            return limit;
        }

    }

    /**
     * A cache that records which of its overrides the client calls, and whether the lock of the base class is held then. The
     * lock is private; it is read here by reflection.
     */
    static class RecordingCache<K> extends StoringCache<K> {

        private final List<String> calls;

        private final Object lock;

        RecordingCache(RedisCodec<K, ?> codec, ClientSideCachingOptions options, CacheStorage storage, List<String> calls) {

            super(codec, options, storage);

            this.calls = calls;
            this.lock = ReflectionTestUtils.getField(this, AbstractCache.class, "lock");
        }

        static CacheFactory factory(CacheStorage storage, List<String> calls) {

            return new CacheFactory() {

                @Override
                public <K> AbstractCache<K> create(ClientSideCachingOptions options, RedisCodec<K, ?> codec) {
                    return new RecordingCache<>(codec, options, storage, calls);
                }

            };
        }

        private void record(String method) {
            calls.add(method + (Thread.holdsLock(lock) ? " under the lock" : " without the lock"));
        }

        @Override
        public CacheEntry get(CacheKey key) {
            record("get");
            return super.get(key);
        }

        @Override
        public CacheEntry set(CacheKey key, byte[] reply) {
            record("set");
            return super.set(key, reply);
        }

        @Override
        public CacheEntry delete(CacheKey key) {
            record("delete");
            return super.delete(key);
        }

        @Override
        public boolean deleteByEncodedRedisKey(ByteBuffer redisKey) {
            record("deleteByEncodedRedisKey");
            return super.deleteByEncodedRedisKey(redisKey);
        }

        @Override
        public int flush() {
            record("flush");
            return super.flush();
        }

    }

}
