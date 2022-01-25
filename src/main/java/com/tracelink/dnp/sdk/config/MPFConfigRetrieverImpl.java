/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.config;

import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.AppMessageInfo;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.MessageService;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev1.MessageTopic;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev1.MessageType;
import com.tracelink.dnp.sdk.context.worldview.common.BootstrapServerCache;
import com.tracelink.dnp.sdk.exceptions.TooManyRetriesException;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.mpf.utils.MPFExecutorUtils;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.kafka.client.util.TLSystemUtils;
import io.reactivex.Flowable;
import io.reactivex.Single;
import io.reactivex.functions.BiFunction;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TYPE_CONFIG_TABLE;

/**
 * The implementation class for mpfConfigRetriever
 */
public class MPFConfigRetrieverImpl implements MPFConfigRetriever {

    private static final String MESSAGE_SERVICE_CONFIG_TABLE = "MESSAGE_SERVICES_TABLE";
    private static final String MESSAGE_TOPIC_CONFIG_TABLE = "MESSAGE_TOPICS_TABLE";
    private static final String APP_MESSAGE_INFO_TABLE = "APP_MESSAGE_INFO_TABLE";
    private static final String KAFKA_INFO = "KAFKA_INFO";
    private static final String BOOTSTRAP_SERVER_ADDRESS = "bootstrapserveraddress";
    private static final int GET_KAFKAINFO_RETRY_MAX_ATTEMPT = 3;

    private static ContextLogger contextLogger = DnpLoggerFactory.builder().createLogger(MPFConfigRetrieverImpl.class);
    private final RedisClient redisClient;
    private final BootstrapServerCache bootstrapServerCache;


    /**
     * The constructure for MPFConfigRetrieverImpl
     * @param vertx - vertx
     */
    public MPFConfigRetrieverImpl(Vertx vertx) {
        this.redisClient = RedisClientHolder.getInstance(vertx);
        bootstrapServerCache = new BootstrapServerCache(1, 5, TimeUnit.MINUTES);
    }

    @Override
    public Single<MessageType> getConfigForMessageType(String messageTypeFQN) {
        return redisClient.rxGetHashFieldValue(MESSAGE_TYPE_CONFIG_TABLE, messageTypeFQN)
                .observeOn(MPFExecutorUtils.getConsumerThreadPool())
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

    @Override
    public Single<MessageService> getConfigForMessageService(String messageServiceFQN) {
        return redisClient.rxGetHashFieldValue(MESSAGE_SERVICE_CONFIG_TABLE, messageServiceFQN)
                .observeOn(MPFExecutorUtils.getConsumerThreadPool())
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

    @Override
    public Single<MessageTopic> getConfigForMessageTopic(String messageTopicFQN) {
        return redisClient.rxGetHashFieldValue(MESSAGE_TOPIC_CONFIG_TABLE, messageTopicFQN)
                .observeOn(MPFExecutorUtils.getConsumerThreadPool())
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

    @Override
    public Single<AppMessageInfo> getConfigForAppMesssageInfo(String appName) {
        return redisClient.rxGetHashFieldValue(APP_MESSAGE_INFO_TABLE, appName)
                .onErrorResumeNext(err -> {
                    String errMsg;
                    if (err instanceof KeyNotFoundException) {
                        errMsg = String.format("The Message config for App: %s doesn't exist.", appName);
                        return Single.error(new MPFBadRequestException(errMsg));
                    } else {
                        errMsg = String.format("Fail to get Message config for App: %s", appName);
                        return Single.error(new MPFInternalServerErrorException(errMsg));
                    }
                })
                .flatMap(appMessageInfo -> Json.decodeValue(appMessageInfo, AppMessageInfo.class)
                        .toSingle());
    }

    @Override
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
}
