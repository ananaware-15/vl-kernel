package com.tracelink.dnp.sdk.redis;

import com.google.common.collect.Maps;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;

public class RedisClientHolder {

    private static final Map<Vertx, RedisWrapper> INSTANCE_MAP = Maps.newHashMap();

    public static RedisWrapper getInstance(Vertx vertx) {
        return INSTANCE_MAP.computeIfAbsent(vertx,
                vtx -> new RedisWrapper(RedisEnvironment.getRedisAddr(), RedisEnvironment.getRedisPort(), vtx));
    }
}
