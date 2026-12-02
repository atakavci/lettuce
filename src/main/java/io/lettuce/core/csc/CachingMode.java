/*
 * Copyright 2026, Redis Ltd. and Contributors
 * All rights reserved.
 *
 * Licensed under the MIT License.
 */
package io.lettuce.core.csc;

import io.netty.util.AttributeKey;

/**
 * Tracking mode armed on the server for client-side caching. The mode decides which {@code CLIENT TRACKING} variant the
 * handshake sends and whether an eligible read is cached by default.
 *
 * @since 8.0
 */
public enum CachingMode {

    /**
     * {@code CLIENT TRACKING ON}. Every eligible read is cached unless the {@link CachingIntent} excludes it.
     */
    PLAIN,

    /**
     * {@code CLIENT TRACKING ON OPTIN}. An eligible read is cached only if the {@link CachingIntent} selects it; such a read is
     * sent behind {@code CLIENT CACHING YES}.
     */
    OPTIN,

    /**
     * {@code CLIENT TRACKING ON OPTOUT}. Every eligible read is cached unless the {@link CachingIntent} excludes it; an
     * excluded read is sent behind {@code CLIENT CACHING NO}.
     */
    OPTOUT;

    public static final AttributeKey<CachingMode> ARMED_MODE_KEY = AttributeKey.valueOf("lettuce.csc.armedMode");

}
