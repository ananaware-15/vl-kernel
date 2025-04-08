/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Class for interacting with Redis for MPF.
 *
 * @author astucki Created on 24MAR2025
 */
public class MPFRedisClient {

    private TLRedisClient redisClient;
    private static final MPFRedisClient INSTANCE = new MPFRedisClient();
    private final AtomicBoolean initialized = new AtomicBoolean(false);
    private ContextLogger logger;
    private Vertx vertx;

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
    public void init(Vertx vertx, ContextLogger logger) {
        this.vertx = vertx;
        this.logger = logger;
    }

    /**
     * Get the redis client from the provider.
     *
     * @return Completable
     */
    private Completable init() {
        return Single.fromCallable(() -> initialized.compareAndSet(false, true))
                .flatMapCompletable(doInit -> {
                    if (doInit) {
                        String address = RedisEnvironment.getRedisAddr();
                        int port = RedisEnvironment.getRedisPort();
                        logger.info("Initializing MPFRedisClient with address: {}, and port: {}", address, port);
                        TLRedisClientConfig config = new TLRedisClientConfig()
                                .withVertx(vertx)
                                .withHost(address)
                                .withPort(port)
                                .withOwner("mpf"); // This will distinguish from other clients in the registry
                        return TLRedisClientRegistry.getProvider().getClient(config)
                                .doOnSuccess(client -> {
                                    logger.info("Successfully initialized MPFRedisClient", address, port);
                                    this.redisClient = client;
                                })
                                .doOnError(err -> {
                                    logger.error("Error initializing MPFRedisClient", err);
                                    initialized.set(false);
                                })
                                .ignoreElement();
                    }
                    return Completable.complete();
                });
    }

    /**
     * Get the value of key. If the key does not exist the special value 'nil' is returned.
     *
     * @param key       key to fetch from redis
     * @param logger    context logger
     * @return String value stored at the key else return 'nil'
     */
    public Single<String> rxGetKey(String key, ContextLogger logger) {
        return initAndExecute(() -> redisClient.rxGetKey(key, logger));
    }

    /**
     * @param key       key to be set
     * @param secs      time in seconds to be set for expiration
     * @param value     the value to be set for the key
     * @param logger     context logger
     * @return OK for success
     */
    public Single<String> setKeyWithExpiry(String key, long secs, String value, ContextLogger logger) {
        return initAndExecute(() -> redisClient.setKeyWithExpiry(key, secs, value, logger));
    }

    /**
     * Returns the value associated with field in the hash stored at key.
     *
     * @param hashKey the hash key
     * @param field   the key of the hash
     * @return the value associated with field
     */
    public Single<String> rxGetHashFieldValue(String hashKey, String field) {
        return initAndExecute(() -> redisClient.rxGetHashFieldValue(hashKey, field, logger));
    }

    /**
     * Update multiple fields for the given Hash Key.
     *
     * @param key   Key to update
     * @param map   Map of field keys to values
     * @return Completable
     */
    public Completable rxSetMultipleHashFields(String key, Map<String, String> map) {
        return initAndExecute(() -> redisClient.rxSetMultipleHashFields(key, map, logger))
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
        return initAndExecute(() -> redisClient.rxGetMultiHashFieldValue(hashKey, fields, logger));
    }

    /**
     * Acquire lock with wait time, expiry time and threadId
     *
     * @param lockName       the lock name
     * @param waitTimeInMs   wait time in ms for acquiring the lock
     * @param expirationInMs The lock's expiration time in milliseconds. After this duration,
     *                       the lock will be automatically released if not manually released.
     * @param threadId a long value used to acquire lock. The same value is needed to release the lock
     * @return Boolean value. If the value is true then locking is successful
     */
    public Single<Boolean> rxAcquireLockWithExpiry(String lockName,
                                                   long waitTimeInMs,
                                                   long expirationInMs,
                                                   long threadId) {
        return initAndExecute(() ->
                redisClient.rxAcquireLockWithExpiry(lockName, waitTimeInMs, expirationInMs, threadId));
    }

    /**
     * Release lock
     *
     * @param lockName the lock name
     * @param threadId the same long value used for locking
     * @return Completable
     */
    public Completable rxReleaseLock(String lockName, long threadId) {
        return initAndExecuteCompletable(() -> redisClient.rxReleaseLock(lockName, threadId));
    }

    /**
     * Execute operation if MPFRedisClient instance is initialized, otherwise throw IllegalStateException.
     *
     * @param operation Operation to run
     * @return Single of the result
     */
    private <T> Single<T> initAndExecute(Supplier<Single<T>> operation) {
        if (Objects.isNull(vertx) || Objects.isNull(logger)) {
            return Single.error(new IllegalStateException("MPFRedisClient instance has not been initialized"));
        }
        return initialized.get()
                ? operation.get()
                : init().andThen(Single.defer(operation::get));
    }

    /**
     * Execute operation if MPFRedisClient instance is initialized, otherwise throw IllegalStateException.
     *
     * @param operation Operation to run
     * @return Completable of the result
     */
    private Completable initAndExecuteCompletable(Supplier<Completable> operation) {
        if (Objects.isNull(vertx) || Objects.isNull(logger)) {
            return Completable.error(new IllegalStateException("MPFRedisClient instance has not been initialized"));
        }
        return initialized.get()
                ? operation.get()
                : init().andThen(Completable.defer(operation::get));
    }
}
