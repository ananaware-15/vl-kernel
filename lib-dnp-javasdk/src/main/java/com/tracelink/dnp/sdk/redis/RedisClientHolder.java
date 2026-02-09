package com.tracelink.dnp.sdk.redis;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Maps;
import com.tracelink.redisclient.utils.RedisEnvironment;

import java.util.concurrent.ConcurrentMap;

public class RedisClientHolder {

    private static final ConcurrentMap<String, RedisClient> INSTANCE_MAP = Maps.newConcurrentMap();

    public static RedisClient getInstance() {
        return getInstance(RedisEnvironment.getRedisAddr(), RedisEnvironment.getRedisPort());
    }

    public static RedisClient getInstance(String host, int port) {
        return INSTANCE_MAP.computeIfAbsent(getKey(host, port),
                ign -> new RedisClient(host, port));
    }

    private static String getKey(String host, int port) {
        return String.join(":", host, String.valueOf(port));
    }

    @VisibleForTesting
    public static void setInstance(String host, int port, RedisClient redisClient) {
        INSTANCE_MAP.put(getKey(host, port), redisClient);
    }
}
