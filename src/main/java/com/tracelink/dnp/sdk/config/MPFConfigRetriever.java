/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.config;

import com.google.common.cache.Cache;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.AppMessageInfo;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.MessageService;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev1.MessageTopic;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev2.MessageType;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.context.worldview.common.BootstrapServerCache;
import com.tracelink.dnp.sdk.exceptions.TooManyRetriesException;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.kafka.client.util.TLSystemUtils;

import io.reactivex.Flowable;
import io.reactivex.Single;
import io.reactivex.functions.BiFunction;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TYPE_CONFIG_TABLE;

/**
 * Class to retrieve MPF metadata info from Redis
 */
public class MPFConfigRetriever implements TLCache {

    private static final String MESSAGE_SERVICE_CONFIG_TABLE = "MESSAGE_SERVICES_TABLE";
    private static final String MESSAGE_TOPIC_CONFIG_TABLE = "MESSAGE_TOPICS_TABLE";
    private static final String APP_MESSAGE_INFO_TABLE = "APP_MESSAGE_INFO_TABLE";
    private static final String KAFKA_INFO = "KAFKA_INFO";
    private static final String BOOTSTRAP_SERVER_ADDRESS = "bootstrapserveraddress";
    private static final int GET_KAFKAINFO_RETRY_MAX_ATTEMPT = 3;
    private static final String EM_APP_NAME = "environment-manager";

    private static ContextLogger contextLogger = DnpLoggerFactory.builder().createLogger(MPFConfigRetriever.class);
    private RedisClient redisClient;
    private BootstrapServerCache bootstrapServerCache;
    private Cache<String, String> redisCache;

    private static MPFConfigRetriever INSTANCE = new MPFConfigRetriever();
    private volatile boolean initialized = false;

    /**
     * Get config retriever instance.
     *
     * @return Global config retriever instance
     */
    public static MPFConfigRetriever getInstance() {
        return INSTANCE;
    }

    /**
     * Initializes the config retriever instance
     *
     * @param vertx Vertx object to init with
     */
    public synchronized void init(Vertx vertx) {
        if (!initialized) {
            this.redisClient = RedisClientHolder.getInstance(vertx);
            bootstrapServerCache = new BootstrapServerCache(1, 5, TimeUnit.MINUTES);
            this.redisCache = getCache(10_000, 1, TimeUnit.MINUTES);
            initialized = true;
        }
    }

    /**
     * Fetches the message type configuration based on the FQN.
     *
     * @param messageTypeFQN message type fqn
     * @return message type config
     */
    public Single<MessageType> getConfigForMessageType(String messageTypeFQN) {
        return getHashFromCache(MESSAGE_TYPE_CONFIG_TABLE, messageTypeFQN)
                .onErrorResumeNext(err -> {
                    String errMsg;
                    if (err instanceof KeyNotFoundException) {
                        errMsg = String.format("The config for Message Type: %s doesn't exist.", messageTypeFQN);
                        return Single.error(new MPFBadRequestException(errMsg));
                    } else {
                        errMsg = String.format("Fail to get config for Message Type: %s", messageTypeFQN);
                        return Single.error(new MPFInternalServerErrorException(errMsg));
                    }
                })
                .flatMap(messageType -> Json.decodeValue(messageType, MessageType.class)
                        .toSingle());
    }

    /**
     * Fetches the message service configuration based on the FQN.
     *
     * @param messageServiceFQN message service fqn
     * @return message service config
     */
    public Single<MessageService> getConfigForMessageService(String messageServiceFQN) {
        return getHashFromCache(MESSAGE_SERVICE_CONFIG_TABLE, messageServiceFQN)
                .onErrorResumeNext(err -> {
                    String errMsg;

                    if (err instanceof KeyNotFoundException) {
                        errMsg = String.format("The config for Message Service: %s doesn't exist.", messageServiceFQN);
                        return Single.error(new MPFBadRequestException(errMsg));
                    } else {
                        errMsg = String.format("Fail to get config for Message Service: %s", messageServiceFQN);
                        return Single.error(new MPFInternalServerErrorException(errMsg));
                    }
                })
                .flatMap(messageService -> Json.decodeValue(messageService, MessageService.class)
                        .toSingle());
    }

    /**
     * Fetches the message topic configuration based on the FQN.
     *
     * @param messageTopicFQN message topic fqn
     * @return message topic config
     */
    public Single<MessageTopic> getConfigForMessageTopic(String messageTopicFQN) {
        return getHashFromCache(MESSAGE_TOPIC_CONFIG_TABLE, messageTopicFQN)
                .onErrorResumeNext(err -> {
                    String errMsg;
                    if (err instanceof KeyNotFoundException) {
                        errMsg = String.format("The config for Message Topic: %s doesn't exist.", messageTopicFQN);
                        return Single.error(new MPFBadRequestException(errMsg));
                    } else {
                        errMsg = String.format("Fail to get config for Message Topic: %s", messageTopicFQN);
                        return Single.error(new MPFInternalServerErrorException(errMsg));
                    }
                })
                .flatMap(messageTopic -> Json.decodeValue(messageTopic, MessageTopic.class)
                        .toSingle());
    }

    /**
     * Fetches the app message info configuration based on the app name.
     *
     * @param appName app name
     * @return app message info config
     */
    public Single<AppMessageInfo> getConfigForAppMesssageInfo(String appName) {
        ExponentialRetryRx backoff = ExponentialRetryRx.builder()
                .withExponentialDelay(
                        EnvironmentUtils.getDefaultAppConfigExceptionRetryInitialDelayMs(), 1.5)
                .withMaximumRetryCount(
                        EnvironmentUtils.getDefaultAppConfigExceptionRetryCount())
                .build();
        return Single.defer(() -> getHashFromCache(APP_MESSAGE_INFO_TABLE, appName))
                .doOnError((exception) -> {
                    String redisRetrievalException = String.format("Retrying the error occurred"
                                   + " while retrieving app config for %s : ", appName);
                    contextLogger.error(redisRetrievalException, exception);
                })
                .retryWhen(backoff)
                .onErrorResumeNext(err -> {
                    String errMsg;
                    if (err instanceof KeyNotFoundException) {
                        errMsg = String.format("The Message config for App: %s doesn't exist.", appName);
                        // If app config is not found after retrying then restart the pod in kubernetes
                        LivenessManager.getInstance()
                                .setAliveStatusFalse("Missing MPF config for App");
                        return Single.error(new MPFBadRequestException(errMsg));
                    } else {
                        errMsg = String.format("Fail to get Message config for App: %s", appName);
                        // If app config is not found after retrying then restart the pod in kubernetes
                        LivenessManager.getInstance()
                                .setAliveStatusFalse(errMsg);
                        return Single.error(new MPFInternalServerErrorException(errMsg));
                    }
                })
                .flatMap(appMessageInfo -> Json.decodeValue(appMessageInfo, AppMessageInfo.class)
                        .toSingle());
    }

    /**
     * Fetches the app message info configuration for Environment Manager
     *
     * @return app message info config for EM
     */
    public Single<AppMessageInfo> getEnvironmentManagerAppMesssageInfo() {
        ExponentialRetryRx backoff = ExponentialRetryRx.builder()
                .withExponentialDelay(
                        EnvironmentUtils.getDefaultAppConfigExceptionRetryInitialDelayMs(), 1.5)
                .withMaximumRetryCount(
                        EnvironmentUtils.getDefaultAppConfigExceptionRetryCount())
                .build();
        return Single.defer(() -> getHashFromCache(APP_MESSAGE_INFO_TABLE, EM_APP_NAME))
                .doOnError((exception) -> {
                    String redisRetrievalException = String.format("Retrying the error occurred"
                            + " while retrieving app config for %s : ", EM_APP_NAME);
                    contextLogger.error(redisRetrievalException, exception);
                })
                .retryWhen(backoff)
                .onErrorResumeNext(err -> {
                    String errMsg;
                    if (err instanceof KeyNotFoundException) {
                        errMsg = String.format("The Message config for App: %s doesn't exist.", EM_APP_NAME);
                        // If app config is not found after retrying then restart the pod in kubernetes
                        LivenessManager.getInstance()
                                .setAliveStatusFalse("Missing MPF config for App");
                        return Single.error(new MPFBadRequestException(errMsg));
                    } else {
                        errMsg = String.format("Fail to get Message config for App: %s", EM_APP_NAME);
                        // If app config is not found after retrying then restart the pod in kubernetes
                        LivenessManager.getInstance()
                                .setAliveStatusFalse(errMsg);
                        return Single.error(new MPFInternalServerErrorException(errMsg));
                    }
                })
                .flatMap(appMessageInfo -> Json.decodeValue(appMessageInfo, AppMessageInfo.class)
                        .toSingle());
    }

    /**
     * Gets the bootstrap server address from redis.
     *
     * @return bootstrap server address
     */
    public synchronized Single<String> getKafkaBootstrapServerAddress() {
        String clusterNameServerAddress = TLSystemUtils.getSystemEnvKafkaClusterName();
        contextLogger.debug("Getting bootstrap server addresses from cluster {}", clusterNameServerAddress);
        if (TLSystemUtils.LOCALHOST.equals(clusterNameServerAddress)) {
            return Single.just(TLSystemUtils.LOCALHOST);
        } else {
            return getBootstrapFromRedis()
                    .doOnSuccess(res -> contextLogger.debug("Successfully retrieved bootstrap address from redis {}",
                            res))
                    .doOnError(err -> contextLogger.error("RedisClient: Failed to get boostrap address. Retrying: ",
                            err))
                    .retryWhen(errors -> errors
                            .zipWith(Flowable.range(1, GET_KAFKAINFO_RETRY_MAX_ATTEMPT + 1),
                                    retryMaxAttempts)
                            .flatMap(retryCount -> Flowable.timer((long) Math.pow(2, retryCount - 1),
                                    TimeUnit.SECONDS)));
        }
    }

    private Single<String> getHashFromCache(String hashKey, String field) {
        return getHashFromCacheEvent(hashKey, field);
    }

    /**
     * Retrieves the cached data from instance cache. If not found, the data is retrieved from redis
     *
     * @param hashKey the Redis table name
     * @param field   the field name
     * @return a Single
     */
    private Single<String> getHashFromCacheEvent(String hashKey, String field) {
        String key = hashKey + '~' + field;
        switch (hashKey) {
            case MESSAGE_TYPE_CONFIG_TABLE:
            case MESSAGE_SERVICE_CONFIG_TABLE:
            case MESSAGE_TOPIC_CONFIG_TABLE:
            case APP_MESSAGE_INFO_TABLE:
                String val = redisCache.getIfPresent(key);
                if (val != null) {
                    contextLogger.debug(() -> getCacheLog(true, hashKey, field));
                    return Single.just(val);
                } else {
                    contextLogger.debug(() -> getCacheLog(false, hashKey, field));
                    return redisClient.rxGetHashFieldValue(hashKey, field)
                            .doOnSuccess(str -> redisCache.put(key, str));
                }
            default:
                throw new RuntimeException("Invalid Redis cache entry");
        }
    }

    /**
     * Makes the call to redis to get the bootstrap server address.
     *
     * @return bootstrap server address
     */
    private Single<String> getBootstrapFromRedis() {
        String cachedAddress = bootstrapServerCache.getBootstrapServerAddress(BOOTSTRAP_SERVER_ADDRESS);
        if (cachedAddress == null) {
            contextLogger.debug("Cached value for {} not found. Getting from redis", BOOTSTRAP_SERVER_ADDRESS);
            return redisClient.rxGetHashFieldValue(KAFKA_INFO, BOOTSTRAP_SERVER_ADDRESS)
                    .flatMap(address -> {
                        contextLogger.info("Key: {}, Bootstrap address being stored in cache: {}",
                                BOOTSTRAP_SERVER_ADDRESS, address);
                        bootstrapServerCache.putBootstrapServerAddress(BOOTSTRAP_SERVER_ADDRESS, address);
                        return Single.just(address);
                    });
        }
        contextLogger.debug("Found the cached bootstrap address: {}", cachedAddress);
        return Single.just(cachedAddress);
    }

    protected final BiFunction<Throwable, Integer, Integer> retryMaxAttempts = (err, retryCount) -> {
        if (retryCount > GET_KAFKAINFO_RETRY_MAX_ATTEMPT) {
            contextLogger.error("RedisClient: hit the maxAttempts {} trying to get the kafka info",
                    GET_KAFKAINFO_RETRY_MAX_ATTEMPT);
            throw new TooManyRetriesException(err);
        }
        contextLogger.error("retryCount: " + retryCount + " RedisClient: Retrying to get kafka info ", err);
        return retryCount;
    };

    private String getCacheLog(boolean isFound, String hashKey, String field) {
        return String.format("%s %s %s found in cache", hashKey, field, isFound ? "" : "NOT");
    }
}
