/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.kafka.client.admin.TLKafkaClient;
import com.tracelink.wvcache.utils.RedisWrapper;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.reactivex.core.Vertx;

/**
 * Checks the health of Kafka.
 * Created by alyman on 31Aug2021
 */
public class KafkaHealthCheck extends HealthCheck<String> {
    public static final String NAME = "KafkaHealthCheck";
    private final CountDownLatch initLatch = new CountDownLatch(1);
    private TLKafkaClient kafkaClient;
    private static final String KAFKA_INFO = "KAFKA_INFO";
    private static final String BOOTSTRAP_SERVER_ADDRESS = "bootstrapserveraddress";
    private static RedisWrapper redisWrapper;

    /**
     * Constructor for kafka health check.
     *
     * @param vertx  - Vertx instance
     * @param logger - Context logger
     */
    public KafkaHealthCheck(Vertx vertx, ContextLogger logger) {
        super(getHealthCheckConfigs(vertx, logger));

        redisWrapper = new RedisWrapper(vertx);
        initKafkaClient(logger);
    }

    /**
     * Test constructor for kafka health check.
     *
     * @param vertx  - Vertx instance
     * @param logger - Context logger
     * @param testRedisWrapper - test redis wrapper
     */
    public KafkaHealthCheck(Vertx vertx, ContextLogger logger, RedisWrapper testRedisWrapper) {
        super(getHealthCheckConfigs(vertx, logger));

        redisWrapper = testRedisWrapper;
        initKafkaClient(logger);
    }

    private static HealthCheckConfigs<?> getHealthCheckConfigs(Vertx vertx, ContextLogger logger) {
        return new HealthCheckConfigs<>()
                .withName(NAME)
                .withVertx(vertx.getDelegate())
                .withMillisecondsFrequency(60000L)
                .withLogger(logger);
    }

    private void initKafkaClient(ContextLogger logger) {
        redisWrapper.rxGetHashFieldValue(KAFKA_INFO, BOOTSTRAP_SERVER_ADDRESS)
                .doOnSuccess(bootstrapAddress -> setKafkaClient(new TLKafkaClient(bootstrapAddress)))
                .doOnError(ex -> logger.error("Failed to create kafka client", ex))
                .retry()
                .subscribeOn(Schedulers.io())
                .subscribe();
    }

    private void setKafkaClient(TLKafkaClient kafkaClient) {
        this.kafkaClient = kafkaClient;
        logger.info("Acquired Kafka client for health check");
        initLatch.countDown();
    }

    @Override
    protected Handler<Promise<String>> getCheckCommand() {
        logger.info("KafkaHealthCheck WE GOT IN THE METHODDDD!!");
        return promise -> Try.run(() -> {
            if (initLatch.await(5, TimeUnit.SECONDS)) {
                kafkaClient.listAllTopicNames()
                        .doOnSuccess(resp -> logger.info("KafkaHealthCheck listAllTopicNames success"))
                        .doOnSuccess(resp -> promise.complete("success"))
                        .doOnError(promise::fail)
                        .subscribeOn(Schedulers.io())
                        .subscribe();
            } else {
                promise.fail("KafkaClient not initialized");
            }
        }).onFailure(promise::fail);
    }
}
