package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.utils.JavaProxyUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.redisclient.metrics.RedissonMetricsProxy;
import com.tracelink.redisclient.utils.RedisEnvironment;
import org.redisson.api.RedissonClient;

public class RedissonClientUtils {

    /**
     * Unwrap the RedissonClient from the CircuitBreakerProxy and RedissonRxMetricsProxy.
     *
     * @param redissonClient - The RedissonClient
     * @param logger         - Context logger
     * @return the unwrapped RedissonClient
     */
    public static RedissonClient getRedissonClientFromProxy(RedissonClient redissonClient, ContextLogger logger) {
        RedissonClient theClient = Try.of(() -> JavaProxyUtils.getProxyTarget(
                        CircuitBreakerProxy.class,
                        "target",
                        redissonClient,
                        RedissonClient.class))
                .getOrElseGet(ex -> {
                    logger.warn("Failed to retrieve RedissonClient from CircuitBreakerProxy", ex);
                    return redissonClient;
                });

        RedissonClient realClient;
        if (RedisEnvironment.isMetricsEnable()) {
            realClient = Try.of(() -> JavaProxyUtils.getProxyTarget(
                            RedissonMetricsProxy.class,
                            "target",
                            theClient,
                            RedissonClient.class))
                    .getOrElseGet(ex -> {
                        logger.warn("Failed to retrieve RedissonClient from RedissonRxMetricsProxy", ex);
                        return theClient;
                    });
        } else {
            realClient = theClient;
        }
        return realClient;
    }
}
