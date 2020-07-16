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

/**
 * The class for MPFConfigRetrieverRegistry
 */
public class MPFConfigRetrieverRegistry {

    private static MPFConfigRetriever tlMpfConfigRetriever;
    private static volatile boolean initialized = false;

    private MPFConfigRetrieverRegistry() {}

    /**
     * The method to get MPFConfigRetriever
     * @return  MPFConfigRetriever
     */
    public static MPFConfigRetriever getTlMpfConfigRetriever() {
        if (!initialized) {
            throw new IllegalStateException("MPFConfigRetrieverRegistry not initialized");
        }
        return tlMpfConfigRetriever;
    }

    public static MPFConfigRetrieverRegistry getInstance() {
        return MPFConfigRetrieverRegistryInner.INSTANCE;
    }

    /**
     * The method to initialize MPFConfigRetrieverRegistry
     * @param vertx     - vertx
     */
    public synchronized void init(Vertx vertx) {
        if (!initialized) {
            String redisAddr = RedisEnvironment.getRedisAddr();
            int redisPort = RedisEnvironment.getRedisPort();
            tlMpfConfigRetriever = new MPFConfigRetrieverImpl(redisAddr, redisPort, vertx);
            initialized = true;
        }
    }

    private static class MPFConfigRetrieverRegistryInner {
        private static MPFConfigRetrieverRegistry INSTANCE = new MPFConfigRetrieverRegistry();
    }
}
