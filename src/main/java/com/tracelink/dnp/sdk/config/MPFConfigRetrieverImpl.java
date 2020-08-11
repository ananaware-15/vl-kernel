/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.config;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.AppMessageInfo;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.MessageService;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev1.MessageTopic;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev1.MessageType;
import com.tracelink.dnp.sdk.redis.RedisWrapper;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.redisclient.exception.KeyNotFoundException;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

/**
 * The implementation class for mpfConfigRetriever
 */
public class MPFConfigRetrieverImpl implements MPFConfigRetriever {

    private static final String MESSAGE_TYPE_CONFIG_TABLE = "MESSAGE_TYPES_TABLE";
    private static final String MESSAGE_SERVICE_CONFIG_TABLE = "MESSAGE_SERVICES_TABLE";
    private static final String MESSAGE_TOPIC_CONFIG_TABLE = "MESSAGE_TOPICS_TABLE";
    private static final String APP_MESSAGE_INFO_TABLE = "APP_MESSAGE_INFO_TABLE";


    private ContextLogger contextLogger;
    private RedisWrapper redisWrapper;


    /**
     * The constructure for MPFConfigRetrieverImpl
     * @param redisServerAddr   - redis server address
     * @param redisServerPort   - redis server port
     * @param vertx             - vertx
     */
    public MPFConfigRetrieverImpl(String redisServerAddr, int redisServerPort,
                                  Vertx vertx) {
        this.redisWrapper = new RedisWrapper(redisServerAddr, redisServerPort, vertx);
    }

    @Override
    public Single<MessageType> getConfigForMessageType(String messageTypeFQN) {
        return redisWrapper.rxGetHashFieldValue(MESSAGE_TYPE_CONFIG_TABLE, messageTypeFQN)
                .doOnError(err -> {
                    if (err instanceof KeyNotFoundException) {
                        throw new IllegalArgumentException(
                                String.format("The config for Message Type: %s doesn't exist.", messageTypeFQN),
                                err);
                    }
                })
                .flatMap(messageType -> Json.decodeValue(messageType, MessageType.class)
                        .toSingle());
    }

    @Override
    public Single<MessageService> getConfigForMessageService(String messageServiceFQN) {
        return redisWrapper.rxGetHashFieldValue(MESSAGE_SERVICE_CONFIG_TABLE, messageServiceFQN)
                .doOnError(err -> {
                    if (err instanceof KeyNotFoundException) {
                        throw new IllegalArgumentException(
                                String.format("The config for Message Service: %s doesn't exist.", messageServiceFQN),
                                err);
                    }
                })
                .flatMap(messageService -> Json.decodeValue(messageService, MessageService.class)
                        .toSingle());
    }

    @Override
    public Single<MessageTopic> getConfigForMessageTopic(String messageTopicFQN) {
        return redisWrapper.rxGetHashFieldValue(MESSAGE_TOPIC_CONFIG_TABLE, messageTopicFQN)
                .doOnError(err -> {
                    if (err instanceof KeyNotFoundException) {
                        throw new IllegalArgumentException(
                                String.format("The config for Message Topic: %s doesn't exist.", messageTopicFQN),
                                err);
                    }
                })
                .flatMap(messageTopic -> Json.decodeValue(messageTopic, MessageTopic.class)
                        .toSingle());
    }

    @Override
    public Single<AppMessageInfo> getConfigForAppMesssageInfo(String appName) {
        return redisWrapper.rxGetHashFieldValue(APP_MESSAGE_INFO_TABLE, appName)
                .doOnError(err -> {
                    if (err instanceof KeyNotFoundException) {
                        throw new IllegalArgumentException(
                                String.format("The Message config for App: %s doesn't exist.", appName),
                                err);
                    }
                })
                .flatMap(appMessageInfo -> Json.decodeValue(appMessageInfo, AppMessageInfo.class)
                        .toSingle());
    }
}
