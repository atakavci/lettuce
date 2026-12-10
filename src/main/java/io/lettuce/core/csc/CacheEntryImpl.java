/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

/**
 * The {@link CacheEntry} of an {@link AbstractCache}: what the cache knows of one request. It holds no reply: it asks the
 * {@link CacheStorage} of its cache each time it is asked. While the request is being read and no reply is stored yet, the
 * entry is not valid.
 * <p>
 * This class is part of the internal API.
 *
 * @since 8.0
 */
final class CacheEntryImpl implements CacheEntry {

    private final CacheKey key;

    private final CacheStorage storage;

    /**
     * Create a new entry.
     *
     * @param key the request key.
     * @param storage the storage of the cache this entry belongs to.
     */
    CacheEntryImpl(CacheKey key, CacheStorage storage) {
        this.key = key;
        this.storage = storage;
    }

    @Override
    public CacheKey getKey() {
        return key;
    }

    @Override
    public byte[] getReply() {
        return storage.get(key);
    }

    @Override
    public boolean isValid() {
        return storage.get(key) != null;
    }

    @Override
    public String toString() {
        return "CacheEntry [key=" + key + "]";
    }

}
