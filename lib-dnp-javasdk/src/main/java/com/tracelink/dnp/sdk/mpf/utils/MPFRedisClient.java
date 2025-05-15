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
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import org.jetbrains.annotations.TestOnly;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Class for interacting with Redis for MPF.
 *
 * @author astucki Created on 24MAR2025
 */
public class MPFRedisClient {

    public static final String VERTX_CANNOT_BE_NULL = "Vertx cannot be null";
    public static final String LOGGER_CANNOT_BE_NULL = "Logger cannot be null";
    private static final String PARTITION_LOCK_KEY_PREFIX = "MPF-PARTITION-LOCK:";
    private static final long REVOKED_PARTITION_LOCK_THREAD_ID = 0L;
    private static final long ASSIGNED_PARTITION_LOCK_THREAD_ID = 1L;

    private static TLRedisClient redisClient;
    private static MPFRedisClient INSTANCE = new MPFRedisClient();
    private ContextLogger logger;
    private Vertx vertx;
    private final AtomicBoolean usingDedicatedClient = new AtomicBoolean(false);

    private MPFRedisClient() {
    }

    /**
     * Get the singleton instance.
     *
     * @return INSTANCE of MPFRedisClient
     */
    public static MPFRedisClient getInstance() {
        return INSTANCE;
    }

    /**
     * Set the MPFRedisClient singleton instance.  Only for use during tests.
     *
     * @param instance - Global MPFRedisClient instance override
     */
    @TestOnly
    public static void setInstance(MPFRedisClient instance) {
        INSTANCE = instance;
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
     * @param threadId       a long value used to acquire lock. The same value is needed to release the lock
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
     * Acquire lock for topic partition with expiry time and threadId.
     *
     * @param topicPartition    Topic partition to acquire lock for
     * @param consumerGroupName Consumer group trying to acquire lock
     * @param expirationInMs    The lock's expiration time in milliseconds. After this duration,
     *                          the lock will be automatically released if not manually released.
     * @param threadId          a long value used to acquire lock. The same value is needed to release the lock
     * @return Boolean value. If the value is true then locking is successful
     */
    private Single<Boolean> acquirePartitionLock(TopicPartition topicPartition, String consumerGroupName,
                                                long expirationInMs, long threadId) {
        return rxAcquireLockWithExpiry(getPartitionLockKey(topicPartition, consumerGroupName), 0L,
                expirationInMs, threadId);
    }

    /**
     * Acquire lock for a revoked topic partition with expiry time. Will retry if failed to acquire lock for any reason.
     * Use {@link #releaseRevokedPartitionLock(TopicPartition, String, ContextLogger)} to manually release this lock.
     *
     * @param topicPartition    Topic partition to acquire lock for
     * @param consumerGroupName Consumer group trying to acquire lock
     * @param expirationInMs    The lock's expiration time in milliseconds. After this duration,
     *                          the lock will be automatically released if not manually released.
     * @param logger            Context logger
     * @return Boolean value. If the value is true then locking is successful
     */
    public Single<Boolean> acquireRevokedPartitionLock(TopicPartition topicPartition, String consumerGroupName,
                                                       long expirationInMs, ContextLogger logger) {
        ExponentialRetryRx backoff = getPartitionLockRetryBackoff();
        return Single.defer(() -> acquirePartitionLock(topicPartition, consumerGroupName, expirationInMs,
                REVOKED_PARTITION_LOCK_THREAD_ID)
                .doOnError(err -> logger.error("Error acquiring lock for revoked partition " + topicPartition, err))
                .flatMap(lockAcquired -> {
                    if (lockAcquired) {
                        return Single.just(true);
                    } else {
                        // Use same exponential backoff to retry acquiring lock.
                        return Single.error(new RetryableException("Failed to acquire lock for partition "
                                + topicPartition + ". Retrying..."));
                    }
                })).retryWhen(backoff)
                .onErrorReturn(err -> false);
    }

    /**
     * Acquire lock for an assigned partition.
     * Use {@link #releaseAssignedPartitionLock(TopicPartition, String)} to manually release this lock.
     *
     * @param topicPartition    Topic partition to acquire lock for
     * @param consumerGroupName Consumer group trying to acquire lock
     * @param expirationInMs    The lock's expiration time in milliseconds. After this duration,
     *                          the lock will be automatically released if not manually released.
     * @return Boolean value. If the value is true then locking is successful
     */
    public Single<Boolean> acquireAssignedPartitionLock(TopicPartition topicPartition, String consumerGroupName,
                                                        long expirationInMs) {
        return acquirePartitionLock(topicPartition, consumerGroupName, expirationInMs,
                ASSIGNED_PARTITION_LOCK_THREAD_ID);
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

    /**
     * Release partition lock
     *
     * @param topicPartition    Topic partition to release lock for
     * @param consumerGroupName Consumer group trying to release lock
     * @param threadId          the same long value used for locking
     * @return Completable
     */
    private Completable releasePartitionLock(TopicPartition topicPartition, String consumerGroupName, long threadId) {
        ExponentialRetryRx backoff = getPartitionLockRetryBackoff();
        return Completable.defer(() -> getClient().flatMapCompletable(client ->
                        client.rxReleaseLock(getPartitionLockKey(topicPartition, consumerGroupName), threadId)))
                .retryWhen(backoff);
    }

    /**
     * Release lock acquired using {@link #acquireRevokedPartitionLock(TopicPartition, String, long, ContextLogger)}
     * Will repeatedly release the lock until an error is returned indicating the lock is no longer held to be released
     *
     * @param topicPartition    Topic partition to release lock for
     * @param consumerGroupName Consumer group trying to release lock
     * @param logger            Context logger
     * @return Completable
     */
    public Completable releaseRevokedPartitionLock(TopicPartition topicPartition, String consumerGroupName,
                                                   ContextLogger logger) {
        AtomicInteger releaseCount = new AtomicInteger(0);
        return Completable.defer(() ->
                        releasePartitionLock(topicPartition, consumerGroupName, REVOKED_PARTITION_LOCK_THREAD_ID)
                                .doOnComplete(() -> logger.debug(() -> "Released lock for partition " + topicPartition
                                        + " for time " + releaseCount.incrementAndGet())))
                .repeat()
                .onErrorComplete(err -> {
                    logger.debug(() -> "Released lock for partition " + topicPartition + " " + releaseCount.get()
                            + " times");
                    return err instanceof IllegalMonitorStateException
                            || err.getCause() instanceof IllegalMonitorStateException;
                });
    }

    /**
     * Release lock acquired using {@link #acquireAssignedPartitionLock(TopicPartition, String, long)}
     *
     * @param topicPartition    Topic partition to release lock for
     * @param consumerGroupName Consumer group trying to release lock
     * @return Completable
     */
    public Completable releaseAssignedPartitionLock(TopicPartition topicPartition, String consumerGroupName) {
        return releasePartitionLock(topicPartition, consumerGroupName, ASSIGNED_PARTITION_LOCK_THREAD_ID);
    }

    /**
     * Get the key for the redis lock for a given partition.
     *
     * @param topicPartition Partition to get lock key for
     * @return Lock key for the given partition
     */
    private static String getPartitionLockKey(TopicPartition topicPartition, String consumerGroupName) {
        return String.format("%s%s:%s:%s", PARTITION_LOCK_KEY_PREFIX, consumerGroupName, topicPartition.getTopic(),
                topicPartition.getPartition());
    }

    /**
     * Get exponential retry backoff config for acquiring/releasing partition lock.
     *
     * @return Exponential retry backoff config for acquiring/releasing partition lock
     */
    private static ExponentialRetryRx getPartitionLockRetryBackoff() {
        return ExponentialRetryRx.builder()
                .withMaximumRetryCount(3)
                .withExponentialDelay(500, 2)
                // Don't retry releasing lock when wasn't acquired by this thread.
                .withFailOnExceptionClass(IllegalMonitorStateException.class)
                .withFailOnExceptionCheck(ServiceTemporaryUnavailableException.class,
                        err -> err.getCause() instanceof IllegalMonitorStateException)
                .build();
    }
}
