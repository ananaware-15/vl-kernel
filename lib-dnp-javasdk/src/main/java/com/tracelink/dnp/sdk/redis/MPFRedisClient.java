/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.redis;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Class for interacting with Redis for MPF.
 *
 * @author astucki Created on 24MAR2025
 */
public class MPFRedisClient {

    private RedisClient redisClient;
    private static final MPFRedisClient INSTANCE = new MPFRedisClient();
    private final AtomicBoolean initialized = new AtomicBoolean(false);

    private MPFRedisClient() {}

    /**
     * Get the singleton instance.
     *
     * @return INSTANCE of MPFRedisClient
     */
    public static MPFRedisClient getInstance() {
        return INSTANCE;
    }

    /**
     * Init the client.
     *
     * @param vertx     Vertx instance
     * @param logger    ContextLogger
     */
    public synchronized void init(Vertx vertx, ContextLogger logger) {
        if (initialized.compareAndSet(false, true)) {
            String address = RedisEnvironment.getRedisAddr();
            int port = RedisEnvironment.getRedisPort();
            logger.info("Initializing MPFRedisClient with address: {}, and port: {}", address, port);
            this.redisClient = new RedisClient(address, port, vertx);
        }
    }

    /**
     * Returns the value associated with field in the hash stored at key.
     *
     * @param hashKey the hash key
     * @param field   the key of the hash
     * @return the value associated with field
     */
    public Single<String> rxGetHashFieldValue(String hashKey, String field) {
        return executeIfInitialized(() -> redisClient.rxGetHashFieldValue(hashKey, field));
    }

    /**
     * Update multiple fields for the given Hash Key.
     *
     * @param key   Key to update
     * @param map   Map of field keys to values
     * @return Completable
     */
    public Completable rxSetMultipleHashFields(String key, Map<String, String> map) {
        return executeIfInitialized(() -> redisClient.rxSetMultipleHashFields(key, map))
                .ignoreElement();
    }

    /**
     * Get the values for the given hash key and fields.
     *
     * @param hashKey   Hash key
     * @param fields    List of fields to retrieve values for
     * @return Map of fields keys to values
     */
    public Single<Map<String, String>> rxGetMultiHashFieldValue(String hashKey, List<String> fields) {
        return executeIfInitialized(() -> redisClient.rxGetMultiHashFieldValue(hashKey, fields));
    }

    /**
     * Execute operation if MPFRedisClient instance is initialized, otherwise throw IllegalStateException.
     *
     * @param operation Operation to run
     * @return Single of the result
     */
    private <T> Single<T> executeIfInitialized(Supplier<Single<T>> operation) {
        return initialized.get()
                ? operation.get()
                : Single.error(new IllegalStateException("MPFRedisClient instance has not been initialized"));
    }
}
