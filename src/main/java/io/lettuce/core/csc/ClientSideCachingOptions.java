/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import java.util.function.Supplier;

import io.lettuce.core.internal.LettuceAssert;
import io.lettuce.core.metadata.CommandMetadataSource;
import io.lettuce.core.metadata.EligibilityAlgorithm;

/**
 * Immutable configuration of client-side caching, attached to {@link io.lettuce.core.ClientOptions}.
 *
 * @since 8.0
 */
public class ClientSideCachingOptions {

    public static final boolean DEFAULT_ENABLED = false;

    public static final CachingMode DEFAULT_MODE = CachingMode.PLAIN;

    public static final int DEFAULT_MAX_ENTRIES = 10_000;

    private static final ClientSideCachingOptions DISABLED = builder().build();

    private final boolean enabled;

    private final CachingMode mode;

    private final CachingIntent intent;

    private final int maxEntries;

    private final Supplier<EvictionPolicy> evictionPolicy;

    private final CommandMetadataSource commandMetadata;

    private final EligibilityAlgorithm eligibility;

    protected ClientSideCachingOptions(Builder builder) {
        this.enabled = builder.enabled;
        this.mode = builder.mode;
        this.intent = builder.intent;
        this.maxEntries = builder.maxEntries;
        this.evictionPolicy = builder.evictionPolicy;
        this.commandMetadata = builder.commandMetadata;
        this.eligibility = builder.eligibility;
    }

    /**
     * Return a new {@link Builder} to construct {@link ClientSideCachingOptions}.
     *
     * @return a new builder.
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Return options with client-side caching turned off.
     *
     * @return the disabled options.
     */
    public static ClientSideCachingOptions disabled() {
        return DISABLED;
    }

    /**
     * @return {@code true} if caching is turned on for the client's connections.
     */
    public boolean isEnabled() {
        return enabled;
    }

    /**
     * @return the tracking mode to arm on the server.
     */
    public CachingMode getMode() {
        return mode;
    }

    /**
     * @return the application predicate, {@code null} if none is configured.
     */
    public CachingIntent getIntent() {
        return intent;
    }

    /**
     * @return the maximum number of stored replies.
     */
    public int getMaxEntries() {
        return maxEntries;
    }

    /**
     * @return the supplier creating one {@link EvictionPolicy} per store.
     */
    public Supplier<EvictionPolicy> getEvictionPolicy() {
        return evictionPolicy;
    }

    /**
     * @return the source of command metadata.
     */
    public CommandMetadataSource getCommandMetadata() {
        return commandMetadata;
    }

    /**
     * @return the algorithm deciding which commands may be cached at all.
     */
    public EligibilityAlgorithm getEligibility() {
        return eligibility;
    }

    /**
     * Builder for {@link ClientSideCachingOptions}.
     */
    public static class Builder {

        private boolean enabled = DEFAULT_ENABLED;

        private CachingMode mode = DEFAULT_MODE;

        private CachingIntent intent;

        private int maxEntries = DEFAULT_MAX_ENTRIES;

        private Supplier<EvictionPolicy> evictionPolicy = EvictionPolicy.lru();

        private CommandMetadataSource commandMetadata = CommandMetadataSource.nameOnly();

        private EligibilityAlgorithm eligibility = EligibilityAlgorithm.builtin();

        protected Builder() {
        }

        /**
         * Turn caching on or off. Defaults to {@code false}.
         *
         * @param enabled {@code true} to enable caching.
         * @return {@code this}
         */
        public Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        /**
         * Set the tracking mode. Defaults to {@link CachingMode#PLAIN}.
         *
         * @param mode the mode, must not be {@code null}.
         * @return {@code this}
         */
        public Builder mode(CachingMode mode) {

            LettuceAssert.notNull(mode, "CachingMode must not be null");
            this.mode = mode;
            return this;
        }

        /**
         * Set the application predicate. Without it, the default of the mode applies.
         *
         * @param intent the predicate, may be {@code null}.
         * @return {@code this}
         */
        public Builder intent(CachingIntent intent) {
            this.intent = intent;
            return this;
        }

        /**
         * Set the maximum number of stored replies.
         *
         * @param maxEntries the limit, must be greater than zero.
         * @return {@code this}
         */
        public Builder maxEntries(int maxEntries) {

            LettuceAssert.isTrue(maxEntries > 0, "MaxEntries must be greater than zero");
            this.maxEntries = maxEntries;
            return this;
        }

        /**
         * Set the eviction policy. Defaults to {@link EvictionPolicy#lru()}.
         *
         * @param evictionPolicy the supplier creating one policy per store, must not be {@code null}.
         * @return {@code this}
         */
        public Builder evictionPolicy(Supplier<EvictionPolicy> evictionPolicy) {

            LettuceAssert.notNull(evictionPolicy, "EvictionPolicy supplier must not be null");
            this.evictionPolicy = evictionPolicy;
            return this;
        }

        /**
         * Set the source of command metadata. Defaults to {@link CommandMetadataSource#nameOnly()}.
         *
         * @param commandMetadata the source, must not be {@code null}.
         * @return {@code this}
         */
        public Builder commandMetadata(CommandMetadataSource commandMetadata) {

            LettuceAssert.notNull(commandMetadata, "CommandMetadataSource must not be null");
            this.commandMetadata = commandMetadata;
            return this;
        }

        /**
         * Set the eligibility algorithm. Defaults to {@link EligibilityAlgorithm#builtin()}.
         *
         * @param eligibility the algorithm, must not be {@code null}.
         * @return {@code this}
         */
        public Builder eligibility(EligibilityAlgorithm eligibility) {

            LettuceAssert.notNull(eligibility, "EligibilityAlgorithm must not be null");
            this.eligibility = eligibility;
            return this;
        }

        /**
         * Create a new instance of {@link ClientSideCachingOptions}.
         *
         * @return new instance of {@link ClientSideCachingOptions}.
         */
        public ClientSideCachingOptions build() {
            return new ClientSideCachingOptions(this);
        }

    }

}
