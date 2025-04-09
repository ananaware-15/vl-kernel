/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.config;

import com.google.common.cache.Cache;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoAppMessageInfoTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.ActionFetchMessageServiceMessageServiceTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.ActionFetchMessageTopicMessageTopicTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev3.ActionFetchMessageTypeMessageTypeTypeDef;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.worldview.common.BootstrapServerCache;
import com.tracelink.dnp.sdk.exceptions.TooManyRetriesException;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.metrics.ContainerMetricRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.kafka.client.util.TLSystemUtils;
import io.micrometer.core.instrument.Counter;
import io.reactivex.Flowable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.functions.BiFunction;
import io.vertx.reactivex.core.Vertx;

import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_MPF_REDIS_OFFSET_MANAGEMENT;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TOPICS_TABLE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TYPE_CONFIG_TABLE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_13854_NEW_MPF_S3_PREFIX;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_28356_REDIS_READ_WRITE_MESSAGE_STATE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_39147_MESSAGE_TIMER_SERVICE_ID_SUPPORT;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_59440_MPF_REDIS_OFFSET_MANAGEMENT;

/**
 * Class to retrieve MPF metadata info from Redis
 */
public class MPFConfigRetriever implements TLCache {

    protected static final String MESSAGE_SERVICE_CONFIG_TABLE = "MESSAGE_SERVICES_TABLE";
    protected static final String MESSAGE_TOPIC_CONFIG_TABLE = "MESSAGE_TOPICS_TABLE";
    public static final String APP_MESSAGE_INFO_TABLE = "APP_MESSAGE_INFO_TABLE";
    public static final String GLOBAL_TRANSACTION_WORKFLOW_SERVICES = "GLOBAL_MESSAGE_FLOW_SERVICES";
    protected static final String KAFKA_INFO = "KAFKA_INFO";
    protected static final String BOOTSTRAP_SERVER_ADDRESS = "bootstrapserveraddress";
    private static final int GET_KAFKAINFO_RETRY_MAX_ATTEMPT = 3;

    private static final ContextLogger CONTEXT_LOGGER =
            DnpLoggerFactory.builder().createLogger(MPFConfigRetriever.class);
    private BootstrapServerCache bootstrapServerCache;
    private Cache<String, String> redisCache;
    private Counter getAppMsgInfoFailuresCounter;

    private static final MPFConfigRetriever INSTANCE = new MPFConfigRetriever();
    private volatile boolean initialized = false;
    private TLContext tlContext;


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
            bootstrapServerCache = new BootstrapServerCache(1, 5, TimeUnit.MINUTES);
            this.redisCache = getCache(10_000, 1, TimeUnit.MINUTES);
            getAppMsgInfoFailuresCounter = ContainerMetricRegistry.getInstance()
                    .counter("appmsginfo.retrieval.failures");
            initialized = true;
        }
    }

    /**
     * Set the TLContext to use for feature flag lookup.
     *
     * @param context TLContext
     */
    public void setTlContext(TLContext context) {
        this.tlContext = context;
    }

    /**
     * Check the FeatureToggleClient to determine whether to use the new s3 prefix format or not.
     *
     * @return True if new format should be used, else false
     */
    public boolean useNewS3Prefix() {
        validateContextForFlagCheck();
        if (tlContext instanceof DnpContextRx) {
            return useNewS3Prefix((DnpContextRx) tlContext);
        } else if (tlContext instanceof DnpContextJs) {
            return useNewS3Prefix(((DnpContextJs) tlContext).contextRx());
        } else {
            return useNewS3Prefix((DnpContext) tlContext);
        }
    }

    private boolean useNewS3Prefix(DnpContextRx context) {
        return FeatureToggleClient.check(TL_13854_NEW_MPF_S3_PREFIX, getUseNewPrefixValueFromSystem(), context);
    }

    private boolean useNewS3Prefix(DnpContext context) {
        return FeatureToggleClient.check(TL_13854_NEW_MPF_S3_PREFIX, getUseNewPrefixValueFromSystem(), context);
    }

    private boolean getUseNewPrefixValueFromSystem() {
        return Boolean.parseBoolean(System.getProperty(TL_13854_NEW_MPF_S3_PREFIX));
    }

    /**
     * Check the FeatureToggleClient to determine whether to use the message state in REDIS
     *
     * @return True if message state in REDIS should be used, false otherwise
     */
    public boolean useMessageStateInRedis() {
        validateContextForFlagCheck();
        if (tlContext instanceof DnpContextRx) {
            return useMessageStateInRedis((DnpContextRx) tlContext);
        } else if (tlContext instanceof DnpContextJs) {
            return useMessageStateInRedis(((DnpContextJs) tlContext).contextRx());
        } else {
            return useMessageStateInRedis((DnpContext) tlContext);
        }
    }

    private boolean useMessageStateInRedis(DnpContextRx context) {
        return FeatureToggleClient.check(TL_28356_REDIS_READ_WRITE_MESSAGE_STATE, false, context);
    }

    private boolean useMessageStateInRedis(DnpContext context) {
        return FeatureToggleClient.check(TL_28356_REDIS_READ_WRITE_MESSAGE_STATE, false, context);
    }

    /**
     * Check the FeatureToggleClient to determine whether to use the service ID in timers.
     *
     * @return True if service ID in timers should be used, false otherwise
     */
    public boolean useServiceIdInTimers() {
        validateContextForFlagCheck();
        if (tlContext instanceof DnpContextRx) {
            return useServiceIdInTimers((DnpContextRx) tlContext);
        } else if (tlContext instanceof DnpContextJs) {
            return useServiceIdInTimers(((DnpContextJs) tlContext).contextRx());
        } else {
            return useServiceIdInTimers((DnpContext) tlContext);
        }
    }

    private boolean useServiceIdInTimers(DnpContextRx context) {
        return FeatureToggleClient.check(TL_39147_MESSAGE_TIMER_SERVICE_ID_SUPPORT, false, context);
    }

    private boolean useServiceIdInTimers(DnpContext context) {
        return FeatureToggleClient.check(TL_39147_MESSAGE_TIMER_SERVICE_ID_SUPPORT, false, context);
    }

    private void validateContextForFlagCheck() {
        if (Objects.isNull(tlContext)) {
            throw new IllegalArgumentException("MPFConfigRetriever must have instantiated TLContext to run feature "
                    + "flag check");
        }
    }

    /**
     * Indicate if redis offset management is enabled.
     *
     * @return True if enabled, else false
     */
    public boolean useRedisOffsetManagement() {
        if (tlContext instanceof DnpContextRx) {
            return FeatureToggleClient.check(TL_59440_MPF_REDIS_OFFSET_MANAGEMENT, DEFAULT_MPF_REDIS_OFFSET_MANAGEMENT,
                    (DnpContextRx) tlContext);
        } else if (tlContext instanceof DnpContextJs) {
            return FeatureToggleClient.check(TL_59440_MPF_REDIS_OFFSET_MANAGEMENT, DEFAULT_MPF_REDIS_OFFSET_MANAGEMENT,
                    ((DnpContextJs) tlContext).contextRx());
        } else if (tlContext instanceof DnpContext) {
            return FeatureToggleClient.check(TL_59440_MPF_REDIS_OFFSET_MANAGEMENT, DEFAULT_MPF_REDIS_OFFSET_MANAGEMENT,
                    (DnpContext) tlContext);
        }

        return DEFAULT_MPF_REDIS_OFFSET_MANAGEMENT;
    }

    /**
     * Fetches the message type configuration based on the FQN.
     *
     * @param messageTypeFQN message type fqn
     * @return message type config
     */
    public Single<ActionFetchMessageTypeMessageTypeTypeDef> getConfigForMessageType(String messageTypeFQN) {
        return getHashFromCache(MESSAGE_TYPE_CONFIG_TABLE, messageTypeFQN)
                .onErrorResumeNext(err -> {
                    String errMsg;
                    if (err instanceof KeyNotFoundException) {
                        errMsg = String.format("The config for Message Type: %s doesn't exist.", messageTypeFQN);
                        return Single.error(new MPFBadRequestException(errMsg, err));
                    } else {
                        errMsg = String.format("Fail to get config for Message Type: %s", messageTypeFQN);
                        return Single.error(new MPFInternalServerErrorException(errMsg, err));
                    }
                })
                .flatMap(messageType -> Json.decodeValue(messageType, ActionFetchMessageTypeMessageTypeTypeDef.class)
                        .toSingle());
    }

    /**
     * Fetches the message topic configuration based on the FQN.
     *
     * @param messageTopicFQN message topic FQN
     * @return message topic config
     */
    public Single<ActionFetchMessageTopicMessageTopicTypeDef> getConfigForMessageTopic(String messageTopicFQN) {
        return getHashFromCache(MESSAGE_TOPICS_TABLE, messageTopicFQN)
                .onErrorResumeNext(err -> {
                    String errMsg;
                    if (err instanceof KeyNotFoundException) {
                        errMsg = String.format("The config for Message Topic: %s doesn't exist.", messageTopicFQN);
                        return Single.error(new MPFBadRequestException(errMsg, err));
                    } else {
                        errMsg = String.format("Fail to get config for Message Topic: %s", messageTopicFQN);
                        return Single.error(new MPFInternalServerErrorException(errMsg, err));
                    }
                })
                .flatMap(messageType -> Json.decodeValue(messageType, ActionFetchMessageTopicMessageTopicTypeDef.class)
                        .toSingle());
    }


    /**
     * Fetches the message service configuration based on the FQN.
     *
     * @param messageServiceFQN message service fqn
     * @return message service config
     */
    public Single<ActionFetchMessageServiceMessageServiceTypeDef> getConfigForMessageService(String messageServiceFQN) {
        return getHashFromCache(MESSAGE_SERVICE_CONFIG_TABLE, messageServiceFQN)
                .onErrorResumeNext(err -> {
                    String errMsg;

                    if (err instanceof KeyNotFoundException) {
                        errMsg = String.format("The config for Message Service: %s doesn't exist.", messageServiceFQN);
                        return Single.error(new MPFBadRequestException(errMsg, err));
                    } else {
                        errMsg = String.format("Fail to get config for Message Service: %s", messageServiceFQN);
                        return Single.error(new MPFInternalServerErrorException(errMsg, err));
                    }
                })
                .flatMap(messageService -> Json.decodeValue(messageService,
                                ActionFetchMessageServiceMessageServiceTypeDef.class)
                        .toSingle());
    }

    /**
     * Fetches the app message info configuration based on the app name.
     *
     * @param appName             app name
     * @return app message info config
     */
    public Maybe<ActionFetchAppMessageInfoAppMessageInfoTypeDef> getConfigForAppMessageInfo(String appName) {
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
                    CONTEXT_LOGGER.error(redisRetrievalException, exception);
                })
                .retryWhen(backoff).toMaybe()
                .onErrorResumeNext(err -> {
                    CONTEXT_LOGGER.error("Unable to retrieve appMessageInfo for app: {}", appName, err);
                    getAppMsgInfoFailuresCounter.increment();
                    return Maybe.empty();
                })
                .flatMap(appMessageInfo -> Json.decodeValue(appMessageInfo,
                                ActionFetchAppMessageInfoAppMessageInfoTypeDef.class)
                        .toMaybe());
    }

    /**
     * Fetches the list of transaction workflow services for an application from redis.
     *
     * @param appName Application to fetch services for
     * @return List of concatenated services (can be empty String)
     */
    public Single<String> getConfigForTransactionWorkflowMessageServices(String appName) {
        CONTEXT_LOGGER.debug("Checking message services for {}", appName);
        return getHashFromCache(GLOBAL_TRANSACTION_WORKFLOW_SERVICES, appName)
                .onErrorResumeNext(err -> {
                    if (err instanceof KeyNotFoundException) {
                        CONTEXT_LOGGER.debug("No transaction workflow services exist for {}", appName);
                        return Single.just("");
                    } else {
                        CONTEXT_LOGGER.error("Error encountered retrieving transaction workflow services from redis "
                                + "for application: " + appName, err);
                        return Single.error(err);
                    }
                });
    }

    /**
     * Gets the bootstrap server address from redis.
     *
     * @return bootstrap server address
     */
    public synchronized Single<String> getKafkaBootstrapServerAddress() {
        String clusterNameServerAddress = TLSystemUtils.getSystemEnvKafkaClusterName();
        CONTEXT_LOGGER.debug("Getting bootstrap server addresses from cluster {}", clusterNameServerAddress);
        if (TLSystemUtils.LOCALHOST.equals(clusterNameServerAddress)) {
            return Single.just(TLSystemUtils.LOCALHOST);
        } else {
            return getBootstrapFromRedis()
                    .doOnSuccess(res -> CONTEXT_LOGGER.debug("Successfully retrieved bootstrap address from redis {}",
                            res))
                    .doOnError(err -> CONTEXT_LOGGER.error("RedisClient: Failed to get boostrap address. Retrying: ",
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
            case GLOBAL_TRANSACTION_WORKFLOW_SERVICES:
                String val = redisCache.getIfPresent(key);
                if (val != null) {
                    CONTEXT_LOGGER.debug(() -> getCacheLog(true, hashKey, field));
                    return Single.just(val);
                } else {
                    CONTEXT_LOGGER.debug(() -> getCacheLog(false, hashKey, field));
                    return MPFRedisClient.getInstance().rxGetHashFieldValue(hashKey, field)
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
            CONTEXT_LOGGER.debug("Cached value for {} not found. Getting from redis", BOOTSTRAP_SERVER_ADDRESS);
            return MPFRedisClient.getInstance().rxGetHashFieldValue(KAFKA_INFO, BOOTSTRAP_SERVER_ADDRESS)
                    .flatMap(address -> {
                        CONTEXT_LOGGER.info("Key: {}, Bootstrap address being stored in cache: {}",
                                BOOTSTRAP_SERVER_ADDRESS, address);
                        bootstrapServerCache.putBootstrapServerAddress(BOOTSTRAP_SERVER_ADDRESS, address);
                        return Single.just(address);
                    });
        }
        CONTEXT_LOGGER.debug("Found the cached bootstrap address: {}", cachedAddress);
        return Single.just(cachedAddress);
    }

    protected final BiFunction<Throwable, Integer, Integer> retryMaxAttempts = (err, retryCount) -> {
        if (retryCount > GET_KAFKAINFO_RETRY_MAX_ATTEMPT) {
            CONTEXT_LOGGER.error("RedisClient: hit the maxAttempts {} trying to get the kafka info",
                    GET_KAFKAINFO_RETRY_MAX_ATTEMPT, err);
            throw new TooManyRetriesException(err);
        }
        CONTEXT_LOGGER.error("retryCount: " + retryCount + " RedisClient: Retrying to get kafka info ", err);
        return retryCount;
    };

    private String getCacheLog(boolean isFound, String hashKey, String field) {
        return String.format("%s %s %s found in cache", hashKey, field, isFound ? "" : "NOT");
    }
}
