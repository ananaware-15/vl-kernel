package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class RedisHealthCheck extends HealthCheck<String> {
    public static final String NAME = "RedisHealthCheck";

    private final CountDownLatch initLatch = new CountDownLatch(1);
    private TLRedisClient redisClient;

    /**
     * Construct RedisHealthCheck.
     *
     * @param vertx  - Vertx instance
     * @param logger - Context logger
     */
    public RedisHealthCheck(Vertx vertx, ContextLogger logger) {
        super(new HealthCheckConfigs<>()
                .withName(NAME)
                .withVertx(vertx.getDelegate())
                .withMillisecondsFrequency(60000L)
                .withLogger(logger));

        TLRedisClientConfig redisClientConfig = new TLRedisClientConfig()
                .withVertx(vertx)
                .withLogger(logger);

        TLRedisClientRegistry.getProvider()
                .getClient(redisClientConfig)
                .doOnSuccess(this::setRedisClient)
                .doOnError(ex -> logger.error("Failed to create Redis client", ex))
                .retry()
                .subscribeOn(Schedulers.io())
                .subscribe();
    }

    private void setRedisClient(TLRedisClient client) {
        redisClient = client;
        logger.info("Acquired Redis client for health check");
        initLatch.countDown();
    }

    @Override
    protected Handler<Promise<String>> getCheckCommand() {
        return promise -> Try.run(() -> {
            if (initLatch.await(5, TimeUnit.SECONDS)) {
                redisClient.rxPing(logger)
                        .doOnSuccess(resp -> logger.debug("RedisHealthCheck rxPing success: " + resp))
                        .doOnSuccess(promise::complete)
                        .doOnError(promise::fail)
                        .subscribeOn(Schedulers.io())
                        .subscribe();
            } else {
                promise.fail("RedisClient not initialized");
            }
        }).onFailure(promise::fail);
    }
}
