/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import static io.lettuce.TestTags.INTEGRATION_TEST;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.KillArgs;
import io.lettuce.core.KeyValue;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.TestSupport;
import io.lettuce.core.TrackingArgs;
import io.lettuce.core.TrackingInfo;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.event.command.CommandListener;
import io.lettuce.core.event.command.CommandStartedEvent;
import io.lettuce.core.protocol.ProtocolVersion;
import io.lettuce.test.Wait;
import io.lettuce.test.condition.EnabledOnCommand;
import io.lettuce.test.resource.FastShutdown;
import io.lettuce.test.resource.TestClientResources;

/**
 * Integration tests for client-side caching on a standalone {@link RedisClient} connection. Each test follows one of the flows
 * of the design overview: arming, hit, miss that fills the store, miss that does not fill it, read that is not cached.
 */
@Tag(INTEGRATION_TEST)
@EnabledOnCommand("ACL")
class ClientSideCachingIntegrationTests extends TestSupport {

    private RedisClient client;

    /**
     * Connection without client-side caching, used to change data behind the back of the cached connection.
     */
    private StatefulRedisConnection<String, String> control;

    @BeforeEach
    void setUp() {

        client = RedisClient.create(TestClientResources.get(), RedisURI.Builder.redis(host, port).build());

        control = client.connect();
        control.sync().flushall();
    }

    @AfterEach
    void tearDown() {
        FastShutdown.shutdown(client);
    }

    @Test
    void connectionWithoutCachingHasNoCache() {

        assertThat(control.getClientSideCache()).isNull();
        assertThat(client.getOptions().getClientSideCaching().isEnabled()).isFalse();
    }

    @Test
    void plainModeArmsTrackingAndCreatesOneCache() {

        StatefulRedisConnection<String, String> connection = connect(enabled().build());

        assertThat(connection.getClientSideCache()).isNotNull();
        assertThat(connection.getClientSideCache()).isSameAs(connection.getClientSideCache());
        assertThat(connection.getClientSideCache().getSize()).isZero();

        TrackingInfo trackingInfo = connection.sync().clientTrackinginfo();

        assertThat(trackingInfo.getFlags()).contains(TrackingInfo.TrackingFlag.ON);
        assertThat(trackingInfo.getFlags()).doesNotContain(TrackingInfo.TrackingFlag.OPTIN, TrackingInfo.TrackingFlag.OPTOUT);
    }

    @Test
    void connectionUsesTheCacheOfTheConfiguredFactory() {

        control.sync().set(key, "v1");

        List<Cache<?>> created = new CopyOnWriteArrayList<>();

        CacheFactory factory = new CacheFactory() {

            @Override
            public <K> AbstractCache<K> create(ClientSideCachingOptions options, RedisCodec<K, ?> codec) {

                AbstractCache<K> cache = CacheFactory.builtin().create(options, codec);
                created.add(cache);
                return cache;
            }

        };

        StatefulRedisConnection<String, String> connection = connect(enabled().cacheFactory(factory).build());

        assertThat(created).hasSize(1);
        assertThat(connection.getClientSideCache()).isNotNull();

        assertThat(connection.sync().get(key)).isEqualTo("v1");
        assertThat(created.get(0).getSize()).isEqualTo(1);
    }

    @Test
    void missFillsTheStoreAndRepeatedReadIsAHit() {

        control.sync().set(key, "v1");

        StatefulRedisConnection<String, String> connection = connect(enabled().build());
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();

        assertThat(redis.get(key)).isEqualTo("v1");

        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(cache.getStats().getMisses()).isEqualTo(1);
        assertThat(cache.getStats().getHits()).isZero();

        assertThat(redis.get(key)).isEqualTo("v1");
        assertThat(redis.get(key)).isEqualTo("v1");

        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(cache.getStats().getMisses()).isEqualTo(1);
        assertThat(cache.getStats().getHits()).isEqualTo(2);
    }

    @Test
    void hitDoesNotReachTheServer() {

        AtomicInteger getsSentToServer = new AtomicInteger();

        client.addListener(new CommandListener() {

            @Override
            public void commandStarted(CommandStartedEvent event) {
                if ("GET".equals(event.getCommand().getType().toString())) {
                    getsSentToServer.incrementAndGet();
                }
            }

        });

        control.sync().set(key, "v1");

        StatefulRedisConnection<String, String> connection = connect(enabled().build());
        RedisCommands<String, String> redis = connection.sync();

        assertThat(redis.get(key)).isEqualTo("v1");
        assertThat(redis.get(key)).isEqualTo("v1");
        assertThat(redis.get(key)).isEqualTo("v1");

        // the caching writer is outermost: a hit produces no CommandListener event
        assertThat(getsSentToServer).hasValue(1);
        assertThat(connection.getClientSideCache().getStats().getHits()).isEqualTo(2);
    }

    @Test
    void invalidationPushEvictsTheEntry() {

        control.sync().set(key, "v1");

        StatefulRedisConnection<String, String> connection = connect(enabled().build());
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();

        assertThat(redis.get(key)).isEqualTo("v1");
        assertThat(cache.getSize()).isEqualTo(1);

        control.sync().set(key, "v2");

        Wait.untilEquals(0, cache::getSize).waitOrTimeout();

        assertThat(redis.get(key)).isEqualTo("v2");
        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(cache.getStats().getMisses()).isEqualTo(2);

        assertThat(redis.get(key)).isEqualTo("v2");
        assertThat(cache.getStats().getHits()).isEqualTo(1);
    }

    @Test
    void writeOnTheCachedConnectionInvalidatesThroughThePush() {

        StatefulRedisConnection<String, String> connection = connect(enabled().build());
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();

        redis.set(key, "v1");
        assertThat(redis.get(key)).isEqualTo("v1");
        assertThat(cache.getSize()).isEqualTo(1);

        // no local eviction before a write: the server's push is the only source of invalidation
        redis.set(key, "v2");

        Wait.untilEquals(0, cache::getSize).waitOrTimeout();

        assertThat(redis.get(key)).isEqualTo("v2");
    }

    @Test
    void cachesHashAndMultiKeyReads() {

        control.sync().hset("user:1", "name", "ada");
        control.sync().set("a", "1");
        control.sync().set("b", "2");

        StatefulRedisConnection<String, String> connection = connect(enabled().build());
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();

        Map<String, String> first = redis.hgetall("user:1");
        Map<String, String> second = redis.hgetall("user:1");

        assertThat(first).containsEntry("name", "ada").hasSize(1);
        assertThat(second).isEqualTo(first).isNotSameAs(first);

        assertThat(values(redis.mget("a", "b"))).containsExactly("1", "2");
        assertThat(values(redis.mget("a", "b"))).containsExactly("1", "2");

        assertThat(cache.getSize()).isEqualTo(2);
        assertThat(cache.getStats().getHits()).isEqualTo(2);

        // a change of one key drops the multi-key reply that names it
        control.sync().set("b", "3");

        Wait.untilEquals(1, cache::getSize).waitOrTimeout();

        assertThat(values(redis.mget("a", "b"))).containsExactly("1", "3");
    }

    @Test
    void optInCachesOnlyReadsTheIntentSelects() {

        control.sync().hset("user:1", "name", "ada");
        control.sync().set("counter", "1");

        ClientSideCachingOptions options = enabled().mode(CachingMode.OPTIN)
                .intent((command, subcommand, keys) -> "HGETALL".equals(command.toString())).build();

        StatefulRedisConnection<String, String> connection = connect(options);
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();
        List<String> invalidated = collectInvalidations(connection);

        assertThat(redis.clientTrackinginfo().getFlags()).contains(TrackingInfo.TrackingFlag.ON,
                TrackingInfo.TrackingFlag.OPTIN);

        // cached, sent behind CLIENT CACHING YES
        assertThat(redis.hgetall("user:1")).containsEntry("name", "ada");
        assertThat(redis.hgetall("user:1")).containsEntry("name", "ada");

        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(cache.getStats().getMisses()).isEqualTo(1);
        assertThat(cache.getStats().getHits()).isEqualTo(1);

        // eligible but not selected by the intent: the cache is not asked
        assertThat(redis.get("counter")).isEqualTo("1");
        assertThat(redis.get("counter")).isEqualTo("1");

        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(cache.getStats().getMisses()).isEqualTo(1);
        assertThat(cache.getStats().getHits()).isEqualTo(1);

        // the server tracks only the read that went behind CLIENT CACHING YES
        control.sync().set("counter", "2");
        control.sync().hset("user:1", "name", "bob");

        Wait.untilTrue(() -> invalidated.contains("user:1")).waitOrTimeout();
        Wait.untilEquals(0, cache::getSize).waitOrTimeout();

        assertThat(invalidated).doesNotContain("counter");
        assertThat(redis.hgetall("user:1")).containsEntry("name", "bob");
        assertThat(cache.getStats().getRefusedPrefixes()).isZero();
    }

    @Test
    void optInWithoutIntentCachesNothing() {

        control.sync().set(key, "v1");

        StatefulRedisConnection<String, String> connection = connect(enabled().mode(CachingMode.OPTIN).build());
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();

        assertThat(redis.get(key)).isEqualTo("v1");
        assertThat(redis.get(key)).isEqualTo("v1");

        assertThat(cache.getSize()).isZero();
        assertThat(cache.getStats().getMisses()).isZero();
        assertThat(cache.getStats().getHits()).isZero();
    }

    @Test
    void optOutCachesByDefaultAndSkipsReadsTheIntentExcludes() {

        control.sync().set("cached", "1");
        control.sync().set("skipped", "1");

        // an intent that reads the String keys of this client's connections
        CachingIntent notSkipped = (command, subcommand, keys) -> !((String) keys.get(0)).startsWith("skip");

        ClientSideCachingOptions options = enabled().mode(CachingMode.OPTOUT).intent(notSkipped).build();

        StatefulRedisConnection<String, String> connection = connect(options);
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();
        List<String> invalidated = collectInvalidations(connection);

        assertThat(redis.clientTrackinginfo().getFlags()).contains(TrackingInfo.TrackingFlag.ON,
                TrackingInfo.TrackingFlag.OPTOUT);

        assertThat(redis.get("cached")).isEqualTo("1");
        assertThat(redis.get("cached")).isEqualTo("1");

        // excluded by the intent, sent behind CLIENT CACHING NO
        assertThat(redis.get("skipped")).isEqualTo("1");
        assertThat(redis.get("skipped")).isEqualTo("1");

        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(cache.getStats().getMisses()).isEqualTo(1);
        assertThat(cache.getStats().getHits()).isEqualTo(1);

        control.sync().set("skipped", "2");
        control.sync().set("cached", "2");

        Wait.untilTrue(() -> invalidated.contains("cached")).waitOrTimeout();
        Wait.untilEquals(0, cache::getSize).waitOrTimeout();

        // the server did not track the read behind CLIENT CACHING NO
        assertThat(invalidated).doesNotContain("skipped");
        assertThat(redis.get("skipped")).isEqualTo("2");
        assertThat(redis.get("cached")).isEqualTo("2");
        assertThat(cache.getStats().getRefusedPrefixes()).isZero();
    }

    @Test
    void plainModeIntentExcludesRead() {

        control.sync().set("cached", "1");
        control.sync().set("skipped", "1");

        StatefulRedisConnection<String, String> connection = connect(
                enabled().intent((command, subcommand, keys) -> !keys.contains("skipped")).build());
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();

        assertThat(redis.get("cached")).isEqualTo("1");
        assertThat(redis.get("skipped")).isEqualTo("1");
        assertThat(redis.get("skipped")).isEqualTo("1");

        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(cache.getStats().getMisses()).isEqualTo(1);
    }

    @Test
    void ineligibleCommandsAreNotHandled() {

        StatefulRedisConnection<String, String> connection = connect(enabled().build());
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();

        redis.set(key, "v1");
        redis.ttl(key);
        redis.ttl(key);
        redis.dbsize();

        assertThat(cache.getSize()).isZero();
        assertThat(cache.getStats().getMisses()).isZero();
        assertThat(cache.getStats().getHits()).isZero();
    }

    @Test
    void commandsInsideMultiAreNotCached() {

        control.sync().set(key, "v1");

        StatefulRedisConnection<String, String> connection = connect(enabled().build());
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();

        redis.multi();
        redis.get(key);
        redis.get(key);
        assertThat(redis.exec()).hasSize(2);

        assertThat(cache.getSize()).isZero();
        assertThat(cache.getStats().getMisses()).isZero();
        assertThat(cache.getStats().getHits()).isZero();
    }

    @Test
    void errorReplyIsNotStored() {

        control.sync().lpush(key, "element");

        StatefulRedisConnection<String, String> connection = connect(enabled().build());
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();

        assertThatThrownBy(() -> redis.get(key)).isInstanceOf(RedisException.class).hasMessageContaining("WRONGTYPE");
        assertThatThrownBy(() -> redis.get(key)).isInstanceOf(RedisException.class).hasMessageContaining("WRONGTYPE");

        assertThat(cache.getSize()).isZero();
        assertThat(cache.getStats().getMisses()).isEqualTo(2);
        assertThat(cache.getStats().getHits()).isZero();
    }

    @Test
    void applicationEvictsByRedisKeyAndFlushes() {

        control.sync().set("a", "1");
        control.sync().set("b", "2");
        control.sync().set("c", "3");

        StatefulRedisConnection<String, String> connection = connect(enabled().build());
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();

        redis.get("a");
        redis.get("b");
        redis.get("c");
        redis.strlen("a");

        assertThat(cache.getSize()).isEqualTo(4);

        // drops every cached reply that names the key: GET a and STRLEN a
        cache.deleteByRedisKey("a");
        assertThat(cache.getSize()).isEqualTo(2);

        cache.deleteByRedisKey(Arrays.asList("b", "unknown"));
        assertThat(cache.getSize()).isEqualTo(1);

        cache.flush();
        assertThat(cache.getSize()).isZero();

        long misses = cache.getStats().getMisses();
        assertThat(redis.get("a")).isEqualTo("1");
        assertThat(cache.getStats().getMisses()).isEqualTo(misses + 1);
        assertThat(cache.getSize()).isEqualTo(1);
    }

    @Test
    void maxEntriesIsEnforcedByLruEviction() {

        control.sync().set("a", "1");
        control.sync().set("b", "2");
        control.sync().set("c", "3");

        StatefulRedisConnection<String, String> connection = connect(enabled().maxEntries(2).build());
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();

        redis.get("a");
        redis.get("b");
        redis.get("a"); // hit, "b" is now the least recently used entry
        redis.get("c"); // evicts "b"

        assertThat(cache.getSize()).isEqualTo(2);
        assertThat(cache.getStats().getEvictions()).isEqualTo(1);

        long hits = cache.getStats().getHits();
        redis.get("a");
        assertThat(cache.getStats().getHits()).isEqualTo(hits + 1);

        long misses = cache.getStats().getMisses();
        redis.get("b");
        assertThat(cache.getStats().getMisses()).isEqualTo(misses + 1);
        assertThat(cache.getSize()).isEqualTo(2);
    }

    @Test
    void asyncAndReactiveApisAreServedFromTheSameStore() throws Exception {

        control.sync().set(key, "v1");

        StatefulRedisConnection<String, String> connection = connect(enabled().build());
        Cache<String> cache = connection.getClientSideCache();

        assertThat(connection.sync().get(key)).isEqualTo("v1");
        assertThat(cache.getStats().getMisses()).isEqualTo(1);

        assertThat(connection.async().get(key).get(5, TimeUnit.SECONDS)).isEqualTo("v1");
        assertThat(cache.getStats().getHits()).isEqualTo(1);

        assertThat(connection.reactive().get(key).block(Duration.ofSeconds(5))).isEqualTo("v1");
        assertThat(cache.getStats().getHits()).isEqualTo(2);

        assertThat(cache.getStats().getMisses()).isEqualTo(1);
    }

    @Test
    void reactiveMissFillsTheStore() {

        control.sync().set(key, "v1");

        StatefulRedisConnection<String, String> connection = connect(enabled().build());
        Cache<String> cache = connection.getClientSideCache();

        assertThat(connection.reactive().get(key).block(Duration.ofSeconds(5))).isEqualTo("v1");

        Wait.untilEquals(1, cache::getSize).waitOrTimeout();

        assertThat(connection.sync().get(key)).isEqualTo("v1");
        assertThat(cache.getStats().getHits()).isEqualTo(1);
    }

    @Test
    void databaseIndexIsPartOfTheRequest() {

        control.sync().set(key, "db0");
        control.sync().select(1);
        control.sync().set(key, "db1");
        control.sync().select(0);

        StatefulRedisConnection<String, String> connection = connect(enabled().build());
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();

        assertThat(redis.get(key)).isEqualTo("db0");
        assertThat(cache.getSize()).isEqualTo(1);

        // same command and key, another database: never answered from the entry of database 0
        redis.select(1);
        assertThat(redis.get(key)).isEqualTo("db1");

        // reads are not looked up while the switch is in flight, so repeat until the read of database 1 is stored
        Wait.untilTrue(() -> "db1".equals(redis.get(key)) && cache.getSize() == 2).waitOrTimeout();

        long hits = cache.getStats().getHits();
        assertThat(redis.get(key)).isEqualTo("db1");
        assertThat(cache.getStats().getHits()).isEqualTo(hits + 1);

        redis.select(0);
        assertThat(redis.get(key)).isEqualTo("db0");
        assertThat(cache.getSize()).isEqualTo(2);
    }

    @Test
    void resp2ConnectionStaysUsableAndStoresNothing() {

        control.sync().set(key, "v1");

        ClientOptions options = ClientOptions.builder().protocolVersion(ProtocolVersion.RESP2)
                .clientSideCaching(enabled().build()).build();
        client.setOptions(options);

        StatefulRedisConnection<String, String> connection = client.connect();
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();

        // configuration is not proof of tracking: the connection is not armed
        assertThat(redis.clientTrackinginfo().getFlags()).contains(TrackingInfo.TrackingFlag.OFF);

        assertThat(redis.get(key)).isEqualTo("v1");
        assertThat(redis.get(key)).isEqualTo("v1");

        assertThat(cache).isNotNull();
        assertThat(cache.getSize()).isZero();
        assertThat(cache.getStats().getHits()).isZero();
    }

    @Test
    void applicationIssuedTrackingCommandsFail() {

        StatefulRedisConnection<String, String> connection = connect(enabled().build());
        RedisCommands<String, String> redis = connection.sync();

        assertThatThrownBy(() -> redis.clientCaching(true)).isInstanceOf(RedisException.class);
        assertThatThrownBy(() -> redis.clientTracking(TrackingArgs.Builder.enabled(false))).isInstanceOf(RedisException.class);

        // the connection is still armed and usable
        assertThat(redis.clientTrackinginfo().getFlags()).contains(TrackingInfo.TrackingFlag.ON);
        assertThat(redis.ping()).isEqualTo("PONG");
    }

    @Test
    void connectionLossFlushesTheStoreAndReconnectArmsAgain() {

        control.sync().set(key, "v1");

        StatefulRedisConnection<String, String> connection = connect(enabled().build());
        Cache<String> cache = connection.getClientSideCache();
        RedisCommands<String, String> redis = connection.sync();

        assertThat(redis.get(key)).isEqualTo("v1");
        assertThat(cache.getSize()).isEqualTo(1);

        control.sync().clientKill(KillArgs.Builder.id(redis.clientId()));

        Wait.untilEquals(0, cache::getSize).waitOrTimeout();
        Wait.untilTrue(connection::isOpen).waitOrTimeout();

        // the new physical connection ran its own handshake
        assertThat(redis.clientTrackinginfo().getFlags()).contains(TrackingInfo.TrackingFlag.ON);

        assertThat(redis.get(key)).isEqualTo("v1");
        assertThat(cache.getSize()).isEqualTo(1);

        long hits = cache.getStats().getHits();
        assertThat(redis.get(key)).isEqualTo("v1");
        assertThat(cache.getStats().getHits()).isEqualTo(hits + 1);

        // and it is tracked again
        control.sync().set(key, "v2");
        Wait.untilEquals(0, cache::getSize).waitOrTimeout();
        assertThat(redis.get(key)).isEqualTo("v2");
    }

    private static ClientSideCachingOptions.Builder enabled() {
        return ClientSideCachingOptions.builder().enabled(true);
    }

    private StatefulRedisConnection<String, String> connect(ClientSideCachingOptions cachingOptions) {

        client.setOptions(ClientOptions.builder().clientSideCaching(cachingOptions).build());
        return client.connect();
    }

    private static List<String> values(List<KeyValue<String, String>> keyValues) {

        List<String> values = new ArrayList<>(keyValues.size());
        for (KeyValue<String, String> keyValue : keyValues) {
            values.add(keyValue.getValue());
        }
        return values;
    }

    /**
     * Collect the keys of every {@code invalidate} push the connection receives.
     */
    private static List<String> collectInvalidations(StatefulRedisConnection<String, String> connection) {

        List<String> invalidated = new CopyOnWriteArrayList<>();

        connection.addListener(message -> {

            if ("invalidate".equals(message.getType())) {

                Object keys = message.getContent(StringCodec.UTF8::decodeKey).get(1);
                if (keys instanceof Collection) {
                    for (Object invalidatedKey : (Collection<?>) keys) {
                        invalidated.add(String.valueOf(invalidatedKey));
                    }
                }
            }
        });

        return invalidated;
    }

}
