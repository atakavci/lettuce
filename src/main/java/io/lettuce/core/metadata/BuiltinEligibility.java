/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.metadata;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

/**
 * Interim {@link EligibilityAlgorithm}: a built-in list of keyed, read-only commands with a deterministic reply, matched by
 * name. Proof-of-concept content; the eligibility task replaces it with the list derived from the server's command metadata.
 */
enum BuiltinEligibility implements EligibilityAlgorithm {

    INSTANCE;

    private static final Set<String> ELIGIBLE = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
            // strings and bitmaps
            "GET", "GETRANGE", "SUBSTR", "STRLEN", "MGET", "GETBIT", "BITCOUNT", "BITPOS",
            // generic
            "EXISTS", "TYPE",
            // hashes
            "HGET", "HGETALL", "HMGET", "HLEN", "HKEYS", "HVALS", "HEXISTS", "HSTRLEN",
            // lists
            "LLEN", "LRANGE", "LINDEX", "LPOS",
            // sets
            "SCARD", "SISMEMBER", "SMISMEMBER", "SMEMBERS",
            // sorted sets
            "ZCARD", "ZCOUNT", "ZLEXCOUNT", "ZSCORE", "ZMSCORE", "ZRANK", "ZREVRANK", "ZRANGE", "ZREVRANGE", "ZRANGEBYSCORE",
            "ZREVRANGEBYSCORE", "ZRANGEBYLEX", "ZREVRANGEBYLEX",
            // geo
            "GEODIST", "GEOHASH", "GEOPOS",
            // streams
            "XLEN", "XRANGE", "XREVRANGE")));

    @Override
    public boolean isEligible(CommandMetadata record, CommandInvocation invocation) {
        return record != null && ELIGIBLE.contains(record.getName());
    }

}
