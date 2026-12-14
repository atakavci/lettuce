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

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.protocol.CommandArgs;
import io.lettuce.core.protocol.CommandType;

/**
 * Unit tests for the cache of a connection: {@link AbstractCache} with its entries, the reads in flight, fills, invalidation
 * and eviction, its {@link CacheStorage} and the counters, and {@link CacheKey}.
 */
@Tag(UNIT_TEST)
class ClientSideCacheUnitTests {

    private static final byte[] REPLY = "$2\r\nv1\r\n".getBytes(StandardCharsets.US_ASCII);

    private final AbstractCache<String> cache = builtin(ClientSideCachingOptions.builder().enabled(true).build());

    @Test
    void missReservesPlaceholderAndFillTurnsItIntoAnEntry() {

        CacheKey get = get("key");

        assertThat(cache.get(get)).isNull();

        long placeholder = cache.reserve(get);

        // a placeholder is not a stored reply
        assertThat(cache.getSize()).isZero();
        assertThat(cache.get(get)).isNull();

        cache.fill(get, placeholder, REPLY);

        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(cache.get(get).getReply()).isEqualTo(REPLY);
        assertThat(cache.getStats().getMisses()).isEqualTo(2);
        assertThat(cache.getStats().getHits()).isEqualTo(1);
    }

    @Test
    void sameCommandInAnotherDatabaseIsAnotherRequest() {

        CommandArgs<String, String> args = new CommandArgs<>(StringCodec.UTF8).addKey("key");

        CacheKey db0 = CacheKey.create(CommandType.GET, args, 0);
        CacheKey db1 = CacheKey.create(CommandType.GET, args, 1);

        assertThat(db0).isEqualTo(CacheKey.create(CommandType.GET, args, 0)).isNotEqualTo(db1);
        assertThat(db0).isNotEqualTo(CacheKey.create(CommandType.STRLEN, args, 0));

        cache.fill(db0, cache.reserve(db0), REPLY);

        assertThat(cache.get(db1)).isNull();
    }

    @Test
    void releasedPlaceholderStoresNothing() {

        CacheKey get = get("key");
        long placeholder = cache.reserve(get);

        cache.release(get, placeholder);
        cache.fill(get, placeholder, REPLY);

        assertThat(cache.getSize()).isZero();
        assertThat(cache.get(get)).isNull();
    }

    @Test
    void invalidationBeforeTheReplyRemovesThePlaceholder() {

        CacheKey get = get("key");
        long placeholder = cache.reserve(get);

        cache.deleteByRedisKey("key");
        cache.fill(get, placeholder, REPLY);

        assertThat(cache.getSize()).isZero();
    }

    @Test
    void flushBeforeTheReplyRemovesThePlaceholder() {

        CacheKey get = get("key");
        long placeholder = cache.reserve(get);

        cache.flush();
        cache.fill(get, placeholder, REPLY);

        assertThat(cache.getSize()).isZero();
    }

    @Test
    void replyIsStoredOnlyIntoThePlaceholderItsOwnReadReserved() {

        CacheKey get = get("key");

        long first = cache.reserve(get);
        cache.deleteByRedisKey("key");
        long second = cache.reserve(get);

        // the reply of the first read predates the invalidation
        cache.fill(get, first, REPLY);
        assertThat(cache.getSize()).isZero();

        cache.fill(get, second, REPLY);
        assertThat(cache.getSize()).isEqualTo(1);
    }

    @Test
    void concurrentMissesAreNotMergedAndTheSecondFillIsRedundant() {

        CacheKey get = get("key");

        long first = cache.reserve(get);
        long second = cache.reserve(get);

        cache.fill(get, first, REPLY);
        cache.fill(get, second, REPLY);

        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(cache.getStats().getRedundantFills()).isEqualTo(1);
    }

    @Test
    void deleteByRedisKeyDropsEveryReplyThatNamesTheKey() {

        CacheKey getA = get("a");
        CacheKey getB = get("b");
        CacheKey mget = CacheKey.create(CommandType.MGET, new CommandArgs<>(StringCodec.UTF8).addKeys("a", "b"), 0);

        cache.fill(getA, cache.reserve(getA), REPLY);
        cache.fill(getB, cache.reserve(getB), REPLY);
        cache.fill(mget, cache.reserve(mget), REPLY);

        assertThat(cache.getSize()).isEqualTo(3);

        cache.deleteByRedisKey("a");

        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(cache.get(getA)).isNull();
        assertThat(cache.get(mget)).isNull();
        assertThat(cache.get(getB).getReply()).isEqualTo(REPLY);

        cache.deleteByRedisKey(Arrays.asList("b", "unknown"));

        assertThat(cache.getSize()).isZero();
    }

    @Test
    void deleteByEncodedRedisKeyMatchesTheKeyBytesOfAPush() {

        CacheKey get = get("key");
        cache.fill(get, cache.reserve(get), REPLY);

        cache.deleteByEncodedRedisKey(ByteBuffer.wrap("key".getBytes(StandardCharsets.UTF_8)).asReadOnlyBuffer());

        assertThat(cache.getSize()).isZero();
    }

    @Test
    void lruEvictsTheLeastRecentlyUsedEntryAtMaxEntries() {

        AbstractCache<String> bounded = builtin(ClientSideCachingOptions.builder().enabled(true).maxEntries(2).build());

        CacheKey a = get("a");
        CacheKey b = get("b");
        CacheKey c = get("c");

        bounded.fill(a, bounded.reserve(a), REPLY);
        bounded.fill(b, bounded.reserve(b), REPLY);

        assertThat(bounded.get(a)).isNotNull();

        bounded.fill(c, bounded.reserve(c), REPLY);

        assertThat(bounded.getSize()).isEqualTo(2);
        assertThat(bounded.getStats().getEvictions()).isEqualTo(1);
        assertThat(bounded.get(b)).isNull();
        assertThat(bounded.get(a)).isNotNull();
        assertThat(bounded.get(c)).isNotNull();
    }

    @Test
    void storeDoesNotLimitItsSizeWhenThePolicyEvictsNothing() {

        StubPolicy evictsNothing = new StubPolicy();

        AbstractCache<String> unbounded = builtin(ClientSideCachingOptions.builder().enabled(true).maxEntries(1)
                .evictionPolicySupplier(it -> evictsNothing).build());

        CacheKey a = get("a");
        CacheKey b = get("b");

        unbounded.fill(a, unbounded.reserve(a), REPLY);
        unbounded.fill(b, unbounded.reserve(b), REPLY);

        assertThat(evictsNothing.asked).isEqualTo(2);
        assertThat(unbounded.getSize()).isEqualTo(2);
        assertThat(unbounded.getStats().getEvictions()).isZero();
    }

    @Test
    void policyMayEvictTheReplyThatWasJustStored() {

        CacheKey a = get("a");

        StubPolicy evictsNewEntry = new StubPolicy();
        evictsNewEntry.next = a;

        AbstractCache<String> cache = builtin(
                ClientSideCachingOptions.builder().enabled(true).evictionPolicySupplier(it -> evictsNewEntry).build());

        cache.fill(a, cache.reserve(a), REPLY);

        assertThat(cache.getSize()).isZero();
        assertThat(cache.get(a)).isNull();
        assertThat(cache.getStats().getEvictions()).isEqualTo(1);
    }

    @Test
    void policyIsCreatedForItsCacheAndIsAskedAfterEveryStoredReply() {

        List<String> calls = new ArrayList<>();
        AtomicReference<Cache<?>> policyCache = new AtomicReference<>();
        AtomicReference<EvictionPolicy> delegate = new AtomicReference<>();

        EvictionPolicy recording = new EvictionPolicy() {

            @Override
            public EvictionType getType() {
                return delegate.get().getType();
            }

            @Override
            public String getName() {
                return delegate.get().getName();
            }

            @Override
            public void touch(CacheKey key) {
                calls.add("touch");
                delegate.get().touch(key);
            }

            @Override
            public CacheKey evictNext() {
                calls.add("evictNext");
                return delegate.get().evictNext();
            }

            @Override
            public boolean reset(CacheKey key) {
                calls.add("reset");
                return delegate.get().reset(key);
            }

            @Override
            public int resetAll() {
                calls.add("resetAll");
                return delegate.get().resetAll();
            }

        };

        ClientSideCachingOptions options = ClientSideCachingOptions.builder().enabled(true).maxEntries(1)
                .evictionPolicySupplier(it -> {
                    policyCache.set(it);
                    delegate.set(EvictionPolicy.lru().apply(it));
                    return recording;
                }).build();

        AbstractCache<String> bounded = builtin(options);

        assertThat(policyCache.get()).isSameAs(bounded);
        assertThat(bounded.getMaxSize()).isEqualTo(1);
        assertThat(bounded.getEvictionPolicy()).isSameAs(recording);

        CacheKey a = get("a");
        CacheKey b = get("b");

        // a placeholder is not an entry yet
        long reservation = bounded.reserve(a);
        assertThat(calls).isEmpty();

        // the policy is asked after the reply is stored; nothing is due, and a hit does not ask
        bounded.fill(a, reservation, REPLY);
        bounded.get(a);
        assertThat(calls).containsExactly("touch", "evictNext", "touch");

        // one over the maximum: the policy evicts "a", is told that "a" was dropped as for any other entry, and is asked again
        calls.clear();
        bounded.fill(b, bounded.reserve(b), REPLY);
        assertThat(calls).containsExactly("touch", "evictNext", "reset", "evictNext");
        assertThat(bounded.get(a)).isNull();
        assertThat(bounded.getSize()).isEqualTo(1);

        calls.clear();
        bounded.deleteByRedisKey("b");
        bounded.flush();
        assertThat(calls).containsExactly("reset", "resetAll");
    }

    @Test
    void lruEvictsOnlyAboveMaxEntriesInLeastRecentlyUsedOrder() {

        // the cache only tells the policy its maximum here
        EvictionPolicy lru = EvictionPolicy.lru()
                .apply(builtin(ClientSideCachingOptions.builder().enabled(true).maxEntries(1).build()));

        CacheKey a = get("a");
        CacheKey b = get("b");
        CacheKey c = get("c");

        lru.touch(a);
        assertThat(lru.evictNext()).isNull();

        lru.touch(b);
        lru.touch(c);
        lru.touch(a);

        assertThat(lru.getType()).isEqualTo(EvictionPolicy.EvictionType.AGE);
        assertThat(lru.getName()).isEqualTo("LRU");
        assertThat(lru.evictMany(5)).containsExactly(b, c);
        assertThat(lru.evictNext()).isNull();

        assertThat(lru.reset(a)).isTrue();
        assertThat(lru.reset(a)).isFalse();

        lru.touch(b);
        lru.touch(c);
        assertThat(lru.resetAll()).isEqualTo(2);
        assertThat(lru.evictNext()).isNull();
    }

    @Test
    void optionsCreateTheBuiltInCacheByDefault() {

        ClientSideCachingOptions options = ClientSideCachingOptions.builder().enabled(true).build();

        assertThat(options.getCacheFactory().create(options, StringCodec.UTF8)).isInstanceOf(CacheImpl.class);
    }

    @Test
    void optionsKeepTheConfiguredCacheFactory() {

        CacheFactory factory = CacheFactory.builtin(RecordingStorage::new);

        assertThat(ClientSideCachingOptions.builder().cacheFactory(factory).build().getCacheFactory()).isSameAs(factory);
        assertThatThrownBy(() -> ClientSideCachingOptions.builder().cacheFactory(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void storageKeepsStoredRepliesOnlyAndIsToldAboutEveryRemoval() {

        RecordingStorage storage = new RecordingStorage();
        AbstractCache<String> cache = newCache(storage, ClientSideCachingOptions.DEFAULT_MAX_ENTRIES);

        CacheKey a = get("a");
        CacheKey b = get("b");

        long placeholder = cache.reserve(a);

        // a placeholder never reaches the storage
        assertThat(storage.calls).isEmpty();

        cache.fill(a, placeholder, REPLY);
        cache.fill(b, cache.reserve(b), REPLY);

        assertThat(storage.calls).containsExactly("put", "put");
        assertThat(cache.getSize()).isEqualTo(2);
        assertThat(cache.get(a).getReply()).isSameAs(REPLY);

        storage.calls.clear();
        cache.deleteByRedisKey("a");

        assertThat(storage.calls).containsExactly("remove");
        assertThat(storage.replies).containsOnlyKeys(b);

        storage.calls.clear();
        cache.flush();

        assertThat(storage.calls).containsExactly("clear");
        assertThat(storage.replies).isEmpty();
        assertThat(cache.getSize()).isZero();
    }

    @Test
    void storageIsToldToRemoveAnEntryThePolicyEvicts() {

        RecordingStorage storage = new RecordingStorage();
        AbstractCache<String> bounded = newCache(storage, 1);

        CacheKey a = get("a");
        CacheKey b = get("b");

        bounded.fill(a, bounded.reserve(a), REPLY);
        bounded.fill(b, bounded.reserve(b), REPLY);

        assertThat(storage.replies).containsOnlyKeys(b);
        assertThat(bounded.getStats().getEvictions()).isEqualTo(1);
    }

    @Test
    void replyTheStorageDroppedIsAMissAndCanBeStoredAgain() {

        RecordingStorage storage = new RecordingStorage();
        AbstractCache<String> cache = newCache(storage, ClientSideCachingOptions.DEFAULT_MAX_ENTRIES);

        CacheKey a = get("a");

        cache.fill(a, cache.reserve(a), REPLY);

        // the storage drops the reply on its own
        storage.replies.clear();

        assertThat(cache.get(a)).isNull();
        assertThat(cache.getStats().getMisses()).isEqualTo(1);
        assertThat(cache.getStats().getHits()).isZero();

        // the entry is gone, so the next read reserves a placeholder and stores its reply
        cache.fill(a, cache.reserve(a), REPLY);

        assertThat(cache.get(a).getReply()).isSameAs(REPLY);
        assertThat(cache.getStats().getRedundantFills()).isZero();
    }

    @Test
    void builtinFactoryCreatesOneStoragePerCache() {

        List<RecordingStorage> created = new ArrayList<>();

        CacheFactory factory = CacheFactory.builtin(() -> {
            RecordingStorage storage = new RecordingStorage();
            created.add(storage);
            return storage;
        });

        ClientSideCachingOptions options = ClientSideCachingOptions.builder().enabled(true).maxEntries(7).cacheFactory(factory)
                .build();

        Cache<String> first = builtin(options);
        Cache<String> second = builtin(options);

        assertThat(created).hasSize(2);
        assertThat(first).isNotSameAs(second);
        assertThat(first.getMaxSize()).isEqualTo(7);

        first.set(get("a"), REPLY);

        assertThat(created.get(0).size()).isEqualTo(1);
        assertThat(created.get(1).size()).isZero();
        assertThat(second.getSize()).isZero();

        assertThatThrownBy(() -> CacheFactory.builtin(null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CacheFactory.builtin(() -> null).create(options, StringCodec.UTF8))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void cacheStoresAndDeletesByCacheKeyAndReportsWhatItDid() {

        Cache<String> cache = builtin(ClientSideCachingOptions.builder().enabled(true).maxEntries(10).build());

        CacheKey getA = get("a");
        CacheKey getB = get("b");
        CacheKey mget = CacheKey.create(CommandType.MGET, new CommandArgs<>(StringCodec.UTF8).addKeys("a", "b"), 0);

        assertThat(cache.getMaxSize()).isEqualTo(10);
        assertThat(cache.getEvictionPolicy().getName()).isEqualTo("LRU");
        assertThat(cache.hasCacheKey(getA)).isFalse();

        assertThat(cache.set(getA, REPLY).isValid()).isTrue();
        assertThat(cache.set(getB, REPLY).isValid()).isTrue();
        assertThat(cache.set(mget, REPLY).isValid()).isTrue();

        assertThat(cache.getSize()).isEqualTo(3);
        assertThat(cache.hasCacheKey(getA)).isTrue();
        assertThat(cache.get(getA).getReply()).isSameAs(REPLY);

        // by cache key: one entry, the others that read the same Redis key stay
        assertThat(cache.delete(getA)).isNotNull();
        assertThat(cache.delete(getA)).isNull();
        assertThat(cache.getSize()).isEqualTo(2);

        List<CacheEntry> deleted = cache.delete(Arrays.asList(getA, getB));

        assertThat(deleted).hasSize(2);
        assertThat(deleted.get(0)).isNull();
        assertThat(deleted.get(1).getKey()).isEqualTo(getB);
        assertThat(deleted.get(1).isValid()).isFalse();

        // by Redis key: every entry that reads it
        assertThat(cache.set(getA, REPLY).isValid()).isTrue();
        assertThat(cache.deleteByEncodedRedisKeys(Arrays.asList(encoded("a"), encoded("unknown")))).containsExactly(true,
                false);
        assertThat(cache.getSize()).isZero();

        assertThat(cache.set(getB, REPLY).isValid()).isTrue();
        assertThat(cache.deleteByEncodedRedisKey(encoded("b"))).isTrue();
        assertThat(cache.deleteByEncodedRedisKey(encoded("b"))).isFalse();

        cache.set(getA, REPLY);
        cache.set(getB, REPLY);
        assertThat(cache.flush()).isEqualTo(2);
        assertThat(cache.flush()).isZero();
    }

    @Test
    void entryAsksTheCacheEachTimeItIsAsked() {

        Cache<String> cache = builtin(ClientSideCachingOptions.builder().enabled(true).build());

        CacheKey a = get("a");

        assertThat(cache.get(a)).isNull();

        CacheEntry stored = cache.set(a, REPLY);

        assertThat(stored.getKey()).isEqualTo(a);
        assertThat(stored.isValid()).isTrue();
        assertThat(stored.getReply()).isSameAs(REPLY);

        CacheEntry found = cache.get(a);
        CacheEntry deleted = cache.delete(a);

        // an entry holds no reply of its own: all three follow what the cache holds
        assertThat(deleted.getKey()).isEqualTo(a);
        assertThat(Arrays.asList(stored.isValid(), found.isValid(), deleted.isValid())).containsOnly(false);
        assertThat(found.getReply()).isNull();

        byte[] other = "$1\r\n2\r\n".getBytes(StandardCharsets.US_ASCII);
        cache.set(a, other);

        assertThat(found.isValid()).isTrue();
        assertThat(found.getReply()).isSameAs(other);
    }

    @Test
    void cacheKeyKnowsTheReadsInFlightThatReservedIt() {

        CacheKey key = get("a");

        assertThat(key.isReserved()).isFalse();

        key.reserve(1);
        key.reserve(2);

        // reservations are not part of what makes two keys equal
        assertThat(key).isEqualTo(get("a")).hasSameHashCodeAs(get("a"));

        assertThat(key.release(3)).isFalse();
        assertThat(key.release(1)).isTrue();
        assertThat(key.release(1)).isFalse();
        assertThat(key.isReserved()).isTrue();

        key.reserve(4);
        key.releaseAll();

        assertThat(key.release(2)).isFalse();
        assertThat(key.isReserved()).isFalse();
    }

    @Test
    void reservationIsHeldByTheKeyTheCacheKnowsTheRequestBy() {

        CacheKey first = get("a");
        CacheKey second = get("a");

        long reservation = cache.reserve(first);

        // an equal key of another read: the reservation is found, and it is not kept on that key
        assertThat(second.isReserved()).isFalse();

        cache.fill(second, reservation, REPLY);

        assertThat(cache.get(second).getKey()).isSameAs(first);
        assertThat(first.isReserved()).isFalse();
    }

    @Test
    void invalidationGivesUpTheReservationsOnTheKey() {

        CacheKey a = get("a");

        long reservation = cache.reserve(a);
        cache.deleteByRedisKey("a");

        assertThat(a.isReserved()).isFalse();

        // the same key instance is stored again later; the reply of the read that was invalidated stays out
        cache.set(a, REPLY);
        cache.deleteByRedisKey("a");
        cache.reserve(a);
        cache.fill(a, reservation, REPLY);

        assertThat(cache.getSize()).isZero();
    }

    @Test
    void subclassBuildsTheEntriesAndKeepsTheRepliesOfItsCache() {

        List<CacheKey> built = new ArrayList<>();
        Map<CacheKey, byte[]> replies = new HashMap<>();
        ClientSideCachingOptions options = ClientSideCachingOptions.builder().enabled(true).build();

        AbstractCache<String> cache = new AbstractCache<String>(StringCodec.UTF8, options.getMaxEntries(),
                options.getEvictionPolicySupplier()) {

            @Override
            public int flush() {

                int flushed = super.flush();

                replies.clear();

                return flushed;
            }

            @Override
            public int getSize() {
                return replies.size();
            }

            @Override
            protected Entry buildEntry(CacheKey key) {

                built.add(key);

                return new Entry(key) {

                    @Override
                    public byte[] getReply() {
                        return replies.get(key);
                    }

                    @Override
                    protected void store(byte[] reply) {
                        replies.put(key, reply);
                    }

                    @Override
                    protected void remove() {
                        replies.remove(key);
                    }

                };
            }

        };

        CacheKey a = get("a");

        // one entry for the request, built when the read reserves it and kept when the reply is stored
        cache.fill(a, cache.reserve(a), REPLY);
        CacheEntry found = cache.get(a);

        assertThat(built).containsExactly(a);
        assertThat(found.getKey()).isSameAs(a);
        assertThat(found.isValid()).isTrue();
        assertThat(found.getReply()).isSameAs(REPLY);
        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(cache.hasCacheKey(a)).isTrue();

        assertThat(cache.delete(a)).isSameAs(found);
        assertThat(found.isValid()).isFalse();
        assertThat(cache.hasCacheKey(a)).isFalse();

        // an invalidation reaches the subclass through the entry, a flush through flush
        cache.set(a, REPLY);
        cache.deleteByRedisKey("a");
        assertThat(replies).isEmpty();

        cache.set(a, REPLY);
        assertThat(cache.flush()).isEqualTo(1);
        assertThat(replies).isEmpty();
    }

    @Test
    void entryOfTheBaseClassKeepsTheReplyOfItsRequestItself() {

        byte[] other = "$1\r\n2\r\n".getBytes(StandardCharsets.US_ASCII);
        ClientSideCachingOptions options = ClientSideCachingOptions.builder().enabled(true).build();

        // neither a storage nor entries of its own
        AbstractCache<String> cache = new AbstractCache<String>(StringCodec.UTF8, options.getMaxEntries(),
                options.getEvictionPolicySupplier()) {

            @Override
            public int getSize() {
                // the replies are not counted here
                return 0;
            }

        };

        CacheKey a = get("a");

        // a request that is being read has an entry, which is not valid
        long inFlight = cache.reserve(a);

        assertThat(cache.get(a)).isNull();
        assertThat(cache.hasCacheKey(a)).isFalse();

        cache.fill(a, inFlight, REPLY);
        CacheEntry found = cache.get(a);

        assertThat(found).isInstanceOf(AbstractCache.Entry.class);
        assertThat(found.getKey()).isSameAs(a);
        assertThat(found.isValid()).isTrue();
        assertThat(found.getReply()).isSameAs(REPLY);
        assertThat(cache.hasCacheKey(a)).isTrue();

        // a reply that is stored again replaces the one the entry keeps
        assertThat(cache.set(a, other)).isSameAs(found);
        assertThat(found.getReply()).isSameAs(other);

        // an entry that was dropped keeps no reply, also for the one who still holds it
        assertThat(cache.delete(a)).isSameAs(found);
        assertThat(found.isValid()).isFalse();
        assertThat(found.getReply()).isNull();
        assertThat(cache.hasCacheKey(a)).isFalse();

        // an invalidation drops the reply the same way
        CacheEntry again = cache.set(a, REPLY);

        assertThat(again).isNotSameAs(found);
        assertThat(cache.deleteByRedisKey("a")).isTrue();
        assertThat(again.isValid()).isFalse();

        // a flush forgets the request
        cache.set(a, REPLY);
        cache.flush();

        assertThat(cache.get(a)).isNull();
        assertThat(cache.hasCacheKey(a)).isFalse();
    }

    @Test
    void setReportsAReplyThePolicyEvictedRightAway() {

        CacheKey a = get("a");

        StubPolicy evictsNewEntry = new StubPolicy();
        evictsNewEntry.next = a;

        Cache<String> cache = builtin(
                ClientSideCachingOptions.builder().enabled(true).evictionPolicySupplier(it -> evictsNewEntry).build());

        assertThat(cache.set(a, REPLY).isValid()).isFalse();
        assertThat(cache.hasCacheKey(a)).isFalse();
    }

    @Test
    void cacheKeyNamesItsCommandAndItsRedisKeys() {

        CacheKey mget = CacheKey.create(CommandType.MGET, new CommandArgs<>(StringCodec.UTF8).addKeys("a", "b"), 0);

        assertThat(mget.getCommand()).isEqualTo("MGET");
        assertThat(mget.getRedisKeys()).containsExactly(encoded("a"), encoded("b"));

        // the buffers belong to the caller: reading one does not change what the key hands out next
        ByteBuffer first = mget.getRedisKeys().get(0);
        first.get();

        assertThat(mget.getRedisKeys()).containsExactly(encoded("a"), encoded("b"));
        assertThat(first.isReadOnly()).isTrue();

        assertThat(CacheKey.create(CommandType.PING, null, 0).getRedisKeys()).isEmpty();
    }

    @Test
    void cacheKeyKeepsItsOwnCopyOfTheRedisKeys() {

        byte[] redisKey = "key".getBytes(StandardCharsets.UTF_8);

        CacheKey get = CacheKey.create(CommandType.GET, new CommandArgs<>(ByteArrayCodec.INSTANCE).addKey(redisKey), 0);

        assertThat(get.getRedisKeys()).containsExactly(encoded("key"));

        // the codec wraps the application's array, the key must not follow a later change of it
        redisKey[0] = 'x';

        assertThat(get.getRedisKeys()).containsExactly(encoded("key"));
    }

    @Test
    void deleteByCacheKeyDropsTheReadsInFlightOfTheRequest() {

        CacheKey a = get("a");

        long inFlight = cache.reserve(a);

        // nothing is stored yet, so nothing is reported as deleted
        assertThat(cache.delete(a)).isNull();

        cache.fill(a, inFlight, REPLY);

        assertThat(cache.getSize()).isZero();
        assertThat(cache.hasCacheKey(a)).isFalse();
    }

    @Test
    void requestHasOneEntryWhileItIsReadAndOnceItIsStored() {

        CacheKey a = get("a");
        byte[] other = "$1\r\n2\r\n".getBytes(StandardCharsets.US_ASCII);

        CacheEntry stored = cache.set(a, REPLY);

        // a read that missed just before the reply was stored
        long inFlight = cache.reserve(a);

        assertThat(cache.get(a)).isSameAs(stored);

        cache.fill(a, inFlight, other);

        assertThat(cache.get(a)).isSameAs(stored);
        assertThat(stored.getReply()).isSameAs(other);
        assertThat(cache.getSize()).isEqualTo(1);
        assertThat(cache.getStats().getRedundantFills()).isZero();
    }

    /**
     * A storage on a map that records what it is asked to change.
     */
    private static class RecordingStorage implements CacheStorage {

        final Map<CacheKey, byte[]> replies = new HashMap<>();

        final List<String> calls = new ArrayList<>();

        @Override
        public byte[] get(CacheKey key) {
            return replies.get(key);
        }

        @Override
        public void put(CacheKey key, byte[] reply) {
            calls.add("put");
            replies.put(key, reply);
        }

        @Override
        public boolean remove(CacheKey key) {
            calls.add("remove");
            return replies.remove(key) != null;
        }

        @Override
        public void clear() {
            calls.add("clear");
            replies.clear();
        }

        @Override
        public int size() {
            return replies.size();
        }

    }

    /**
     * A policy that tracks nothing and evicts the key it is told to, once.
     */
    private static class StubPolicy implements EvictionPolicy {

        private CacheKey next;

        private int asked;

        @Override
        public EvictionType getType() {
            return EvictionType.MISC;
        }

        @Override
        public String getName() {
            return "stub";
        }

        @Override
        public void touch(CacheKey key) {
        }

        @Override
        public CacheKey evictNext() {
            asked++;

            // a policy stops tracking the key it returns
            CacheKey evicted = next;
            next = null;
            return evicted;
        }

        @Override
        public boolean reset(CacheKey key) {
            return false;
        }

        @Override
        public int resetAll() {
            return 0;
        }

    }

    private static AbstractCache<String> newCache(CacheStorage storage, int maxEntries) {

        ClientSideCachingOptions options = ClientSideCachingOptions.builder().enabled(true).maxEntries(maxEntries)
                .cacheFactory(CacheFactory.builtin(() -> storage)).build();

        return builtin(options);
    }

    private static AbstractCache<String> builtin(ClientSideCachingOptions options) {
        return options.getCacheFactory().create(options, StringCodec.UTF8);
    }

    private static CacheKey get(String redisKey) {
        return CacheKey.create(CommandType.GET, new CommandArgs<>(StringCodec.UTF8).addKey(redisKey), 0);
    }

    private static ByteBuffer encoded(String redisKey) {
        return ByteBuffer.wrap(redisKey.getBytes(StandardCharsets.UTF_8));
    }

}
