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
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Class for interacting with Redis for MPF.
 *
 * @author astucki Created on 24MAR2025
 */
public class MPFRedisClient {

    public static final String VERTX_CANNOT_BE_NULL = "Vertx cannot be null";
    public static final String LOGGER_CANNOT_BE_NULL = "Logger cannot be null";
    private static TLRedisClient redisClient;
    private static final MPFRedisClient INSTANCE = new MPFRedisClient();
    private ContextLogger logger;
    private Vertx vertx;
    private final AtomicBoolean usingDedicatedClient = new AtomicBoolean(false);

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
        if (Objects.isNull(vertx)) {
            throw new IllegalStateException(VERTX_CANNOT_BE_NULL);
        } else if (Objects.isNull(logger)) {
            throw new IllegalStateException(LOGGER_CANNOT_BE_NULL);
        }
        this.vertx = vertx;
        this.logger = logger;
    }

    /**
     * Get the redis client from the provider.
     *
     * @return Completable
     */
    private Single<TLRedisClient> getClient() {
        if (Objects.isNull(vertx) || Objects.isNull(logger)) {
            return Single.error(new IllegalStateException("MPFRedisClient instance has not been initialized"));
        }
        boolean useDedicatedClient = MPFConfigRetriever.getInstance().useMpfOwnedRedisClient();
        if (useDedicatedClient && usingDedicatedClient.compareAndSet(false, true)) {
            redisClient = null;
        } else if (!useDedicatedClient && usingDedicatedClient.compareAndSet(true, false)) {
            redisClient = null;
        }
        return Single.fromCallable(() -> Objects.isNull(redisClient))
                .flatMap(doInit -> {
                    if (doInit) {
                        String address = RedisEnvironment.getRedisAddr();
                        int port = RedisEnvironment.getRedisPort();
                        logger.info("Initializing MPFRedisClient with address: {}, and port: {}. This client "
                                        + "WILL {}be a dedicated MPF redis client", address, port,
                                useDedicatedClient ? "" : "NOT ");
                        TLRedisClientConfig config = new TLRedisClientConfig()
                                .withVertx(vertx)
                                .withHost(address)
                                .withPort(port);
                        if (useDedicatedClient) {
                            config.withOwner("mpf"); // This will distinguish from other clients in the registry
                        }
                        return TLRedisClientRegistry.getProvider().getClient(config)
                                .doOnSuccess(client -> {
                                    logger.info("Successfully initialized MPFRedisClient", address, port);
                                    this.redisClient = client;
                                })
                                .doOnError(err -> {
                                    logger.error("Error initializing MPFRedisClient", err);
                                });
                    }
                    return Single.just(redisClient);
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
        return getClient()
                .flatMap(client -> client.rxGetKey(key, logger));
    }

    /**
     * @param key       key to be set
     * @param secs      time in seconds to be set for expiration
     * @param value     the value to be set for the key
     * @param logger     context logger
     * @return OK for success
     */
    public Single<String> setKeyWithExpiry(String key, long secs, String value, ContextLogger logger) {
        return getClient().flatMap(client -> client.setKeyWithExpiry(key, secs, value, logger));
    }

    /**
     * Returns the value associated with field in the hash stored at key.
     *
     * @param hashKey the hash key
     * @param field   the key of the hash
     * @return the value associated with field
     */
    public Single<String> rxGetHashFieldValue(String hashKey, String field) {
        return getClient().flatMap(client -> client.rxGetHashFieldValue(hashKey, field, logger));
    }

    /**
     * Update multiple fields for the given Hash Key.
     *
     * @param key   Key to update
     * @param map   Map of field keys to values
     * @return Completable
     */
    public Completable rxSetMultipleHashFields(String key, Map<String, String> map) {
        return getClient().flatMap(client -> client.rxSetMultipleHashFields(key, map, logger))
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
        return getClient().flatMap(client -> client.rxGetMultiHashFieldValue(hashKey, fields, logger));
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
        return getClient().flatMap(client ->
                client.rxAcquireLockWithExpiry(lockName, waitTimeInMs, expirationInMs, threadId));
    }

    /**
     * Release lock
     *
     * @param lockName the lock name
     * @param threadId the same long value used for locking
     * @return Completable
     */
    public Completable rxReleaseLock(String lockName, long threadId) {
        return getClient().flatMapCompletable(client -> client.rxReleaseLock(lockName, threadId));
    }
}
