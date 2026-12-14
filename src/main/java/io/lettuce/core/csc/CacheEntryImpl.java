/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

/**
 * The {@link CacheEntry} of the built-in cache: what the cache knows of one request. It holds no reply: it asks the
 * {@link CacheStorage} of its cache each time it is asked. While the request is being read and no reply is stored yet, the
 * entry is not valid.
 * <p>
 * This class is part of the internal API.
 *
 * @since 8.0
 */
final class CacheEntryImpl extends AbstractCache.Entry {

    private final CacheStorage storage;

    /**
     * Create a new entry.
     *
     * @param key the request key.
     * @param storage the storage of the cache this entry belongs to.
     */
    CacheEntryImpl(CacheKey key, CacheStorage storage) {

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

    @Override
    public String toString() {
        return "CacheEntry [key=" + getKey() + "]";
    }

}
