/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import static io.lettuce.TestTags.UNIT_TEST;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.CommandArgsAccessor;
import io.lettuce.core.protocol.CommandType;

/**
 * Unit tests for {@link CacheStoreImpl}: placeholders, fills, invalidation, eviction and the counters.
 */
@Tag(UNIT_TEST)
class ClientSideCacheUnitTests {

    private static final byte[] REPLY = "$2\r\nv1\r\n".getBytes(StandardCharsets.US_ASCII);

    private final CacheStoreImpl<String, String> cache = newCache(ClientSideCachingOptions.builder().enabled(true).build());

    @Test
    void missReservesPlaceholderAndFillTurnsItIntoAnEntry() {

        CacheKey get = get("key");

        assertThat(cache.lookup(get)).isNull();

        long placeholder = cache.reserve(get, redisKeys("key"));

        // a placeholder is not a stored reply
        assertThat(cache.size()).isZero();
        assertThat(cache.lookup(get)).isNull();

        cache.fill(get, placeholder, REPLY);

        assertThat(cache.size()).isEqualTo(1);
        assertThat(cache.lookup(get)).isEqualTo(REPLY);
        assertThat(cache.statistics().getMisses()).isEqualTo(2);
        assertThat(cache.statistics().getHits()).isEqualTo(1);
    }

    @Test
    void sameCommandInAnotherDatabaseIsAnotherRequest() {

        CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8).addKey("key");

        CacheKey db0 = CacheKey.create(CommandType.GET, args, 0);
        CacheKey db1 = CacheKey.create(CommandType.GET, args, 1);

        assertThat(db0).isEqualTo(CacheKey.create(CommandType.GET, args, 0)).isNotEqualTo(db1);
        assertThat(db0).isNotEqualTo(CacheKey.create(CommandType.STRLEN, args, 0));

        cache.fill(db0, cache.reserve(db0, redisKeys("key")), REPLY);

        assertThat(cache.lookup(db1)).isNull();
    }

    @Test
    void releasedPlaceholderStoresNothing() {

        CacheKey get = get("key");
        long placeholder = cache.reserve(get, redisKeys("key"));

        cache.release(get, placeholder);
        cache.fill(get, placeholder, REPLY);

        assertThat(cache.size()).isZero();
        assertThat(cache.lookup(get)).isNull();
    }

    @Test
    void invalidationBeforeTheReplyRemovesThePlaceholder() {

        CacheKey get = get("key");
        long placeholder = cache.reserve(get, redisKeys("key"));

        cache.evictByRedisKey("key");
        cache.fill(get, placeholder, REPLY);

        assertThat(cache.size()).isZero();
    }

    @Test
    void flushBeforeTheReplyRemovesThePlaceholder() {

        CacheKey get = get("key");
        long placeholder = cache.reserve(get, redisKeys("key"));

        cache.flush();
        cache.fill(get, placeholder, REPLY);

        assertThat(cache.size()).isZero();
    }

    @Test
    void replyIsStoredOnlyIntoThePlaceholderItsOwnReadReserved() {

        CacheKey get = get("key");

        long first = cache.reserve(get, redisKeys("key"));
        cache.evictByRedisKey("key");
        long second = cache.reserve(get, redisKeys("key"));

        // the reply of the first read predates the invalidation
        cache.fill(get, first, REPLY);
        assertThat(cache.size()).isZero();

        cache.fill(get, second, REPLY);
        assertThat(cache.size()).isEqualTo(1);
    }

    @Test
    void concurrentMissesAreNotMergedAndTheSecondFillIsRedundant() {

        CacheKey get = get("key");

        long first = cache.reserve(get, redisKeys("key"));
        long second = cache.reserve(get, redisKeys("key"));

        cache.fill(get, first, REPLY);
        cache.fill(get, second, REPLY);

        assertThat(cache.size()).isEqualTo(1);
        assertThat(cache.statistics().getRedundantFills()).isEqualTo(1);
    }

    @Test
    void evictByRedisKeyDropsEveryReplyThatNamesTheKey() {

        CacheKey getA = get("a");
        CacheKey getB = get("b");
        CacheKey mget = CacheKey.create(CommandType.MGET, new CommandArgs<>(StringCodec.UTF8).addKeys("a", "b"), 0);

        cache.fill(getA, cache.reserve(getA, redisKeys("a")), REPLY);
        cache.fill(getB, cache.reserve(getB, redisKeys("b")), REPLY);
        cache.fill(mget, cache.reserve(mget, redisKeys("a", "b")), REPLY);

        assertThat(cache.size()).isEqualTo(3);

        cache.evictByRedisKey("a");

        assertThat(cache.size()).isEqualTo(1);
        assertThat(cache.lookup(getA)).isNull();
        assertThat(cache.lookup(mget)).isNull();
        assertThat(cache.lookup(getB)).isEqualTo(REPLY);

        cache.evictByRedisKey(Arrays.asList("b", "unknown"));

        assertThat(cache.size()).isZero();
    }

    @Test
    void evictByEncodedRedisKeyMatchesTheKeyBytesOfAPush() {

        CacheKey get = get("key");
        cache.fill(get, cache.reserve(get, redisKeys("key")), REPLY);

        cache.evictByEncodedRedisKey(ByteBuffer.wrap("key".getBytes(StandardCharsets.UTF_8)).asReadOnlyBuffer());

        assertThat(cache.size()).isZero();
    }

    @Test
    void lruEvictsTheLeastRecentlyUsedEntryAtMaxEntries() {

        CacheStoreImpl<String, String> bounded = newCache(
                ClientSideCachingOptions.builder().enabled(true).maxEntries(2).build());

        CacheKey a = get("a");
        CacheKey b = get("b");
        CacheKey c = get("c");

        bounded.fill(a, bounded.reserve(a, redisKeys("a")), REPLY);
        bounded.fill(b, bounded.reserve(b, redisKeys("b")), REPLY);

        assertThat(bounded.lookup(a)).isNotNull();

        bounded.fill(c, bounded.reserve(c, redisKeys("c")), REPLY);

        assertThat(bounded.size()).isEqualTo(2);
        assertThat(bounded.statistics().getEvictions()).isEqualTo(1);
        assertThat(bounded.lookup(b)).isNull();
        assertThat(bounded.lookup(a)).isNotNull();
        assertThat(bounded.lookup(c)).isNotNull();
    }

    @Test
    void wrongVictimKeepsMaxEntriesAndDoesNotStoreTheNewReply() {

        EvictionPolicy namesNoVictim = new EvictionPolicy() {

            @Override
            public String name() {
                return "none";
            }

            @Override
            public void onInsert(CacheKey key, int payloadBytes) {
            }

            @Override
            public void onAccess(CacheKey key) {
            }

            @Override
            public void onRemove(CacheKey key) {
            }

            @Override
            public void onClear() {
            }

            @Override
            public CacheKey selectVictim() {
                return get("not-stored");
            }

        };

        CacheStoreImpl<String, String> bounded = newCache(
                ClientSideCachingOptions.builder().enabled(true).maxEntries(1).evictionPolicy(() -> namesNoVictim).build());

        CacheKey a = get("a");
        CacheKey b = get("b");

        bounded.fill(a, bounded.reserve(a, redisKeys("a")), REPLY);
        bounded.fill(b, bounded.reserve(b, redisKeys("b")), REPLY);

        assertThat(bounded.size()).isEqualTo(1);
        assertThat(bounded.statistics().getEvictionFailures()).isEqualTo(1);
        assertThat(bounded.lookup(a)).isNotNull();
        assertThat(bounded.lookup(b)).isNull();
    }

    private static CacheStoreImpl<String, String> newCache(ClientSideCachingOptions options) {
        return CacheStoreImpl.create(options, StringCodec.UTF8);
    }

    private static CacheKey get(String redisKey) {
        return CacheKey.create(CommandType.GET, new CommandArgs<>(StringCodec.UTF8).addKey(redisKey), 0);
    }

    private static List<ByteBuffer> redisKeys(String... redisKeys) {
        return CommandArgsAccessor.encodeKeys(new CommandArgs<>(StringCodec.UTF8).addKeys(redisKeys));
    }

}
