/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

/**
 * The caching decision taken for one command at dispatch. It travels with the command to the wire layer, which has the last
 * word: it can {@link #notStorable() cancel} the storing that was decided at dispatch.
 *
 * @since 8.0
 */
public final class CachingDecision {

    /**
     * Kind of decision.
     */
    public enum Type {

        /**
         * The command is not handled by the cache and runs as it does without caching.
         */
        BYPASS,

        /**
         * The command is looked up in the cache and, on a miss, its reply is stored.
         */
        LOOKUP_AND_STORE,

        /**
         * The command is an eligible read that is sent to the server without caching.
         */
        SERVER_ONLY
    }

    private static final CachingDecision BYPASS = new CachingDecision(Type.BYPASS, CachingPrefix.NONE, false);

    private final Type type;

    private final CachingPrefix prefix;

    private volatile boolean storable;

    private CachingDecision(Type type, CachingPrefix prefix, boolean storable) {
        this.type = type;
        this.prefix = prefix;
        this.storable = storable;
    }

    /**
     * Return the decision for a command the cache does not handle.
     *
     * @return the shared bypass decision.
     */
    public static CachingDecision bypass() {
        return BYPASS;
    }

    /**
     * Create the decision for a read that is looked up and stored.
     *
     * @param prefix the {@code CLIENT CACHING} prefix to write ahead of the read.
     * @return a new decision.
     */
    public static CachingDecision lookupAndStore(CachingPrefix prefix) {
        return new CachingDecision(Type.LOOKUP_AND_STORE, prefix, true);
    }

    /**
     * Create the decision for an eligible read that is sent to the server without caching.
     *
     * @param prefix the {@code CLIENT CACHING} prefix to write ahead of the read.
     * @return a new decision.
     */
    public static CachingDecision serverOnly(CachingPrefix prefix) {
        return new CachingDecision(Type.SERVER_ONLY, prefix, false);
    }

    /**
     * @return the kind of decision.
     */
    public Type getType() {
        return type;
    }

    /**
     * @return the {@code CLIENT CACHING} prefix to write ahead of the read.
     */
    public CachingPrefix getPrefix() {
        return prefix;
    }

    /**
     * @return {@code true} if the reply may still be stored.
     */
    public boolean isStorable() {
        return storable;
    }

    /**
     * Mark the reply as not to be stored. Called by the wire layer; the flag is never set again.
     */
    public void notStorable() {
        this.storable = false;
    }

    @Override
    public String toString() {
        return type + " [prefix=" + prefix + ", storable=" + storable + "]";
    }

}
