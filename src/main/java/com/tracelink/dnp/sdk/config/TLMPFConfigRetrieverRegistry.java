/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.config;

import com.tracelink.redisclient.utils.RedisEnvironment;
import io.vertx.reactivex.core.Vertx;

public class TLMPFConfigRetrieverRegistry {

    private static TLMPFConfigRetriever tlMpfConfigRetriever;
    private static volatile boolean initialized = false;

    private TLMPFConfigRetrieverRegistry() {}

    public static TLMPFConfigRetriever getTlMpfConfigRetriever() {
        if (!initialized) {
            throw new IllegalStateException("TLMPFConfigRetrieverRegistry not initialized");
        }
        return tlMpfConfigRetriever;
    }

    public static TLMPFConfigRetrieverRegistry getInstance() {
        return TLMPFConfigRetrieverRegistryInner.INSTANCE;
    }

    public synchronized void init(Vertx vertx) {
        String redisAddr = RedisEnvironment.getRedisAddr();
        int redisPort = RedisEnvironment.getRedisPort();
        tlMpfConfigRetriever = new TLMPFConfigRetrieverImpl(redisAddr, redisPort, vertx);
        initialized = true;
    }

    private static class TLMPFConfigRetrieverRegistryInner {
        private static TLMPFConfigRetrieverRegistry INSTANCE = new TLMPFConfigRetrieverRegistry();
    }
}
