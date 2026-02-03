package com.tracelink.dnp.sdk.redis;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Maps;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.ConcurrentMap;

public class RedisClientHolder {

    private static final ConcurrentMap<String, RedisClient> INSTANCE_MAP = Maps.newConcurrentMap();

    public static RedisClient getInstance(Vertx vertx) {
        return getInstance(RedisEnvironment.getRedisAddr(), RedisEnvironment.getRedisPort(), vertx);
    }

    public static RedisClient getInstance(String host, int port, Vertx vertx) {
        return INSTANCE_MAP.computeIfAbsent(getKey(host, port, vertx),
                ign -> new RedisClient(host, port, vertx));
    }

    private static String getKey(String host, int port, Vertx vertx) {
        return String.join(":", host, String.valueOf(port), String.valueOf(vertx.hashCode()));
    }

    @VisibleForTesting
    public static void setInstance(String host, int port, Vertx vertx, RedisClient redisClient) {
        INSTANCE_MAP.put(getKey(host, port, vertx), redisClient);
    }
}
