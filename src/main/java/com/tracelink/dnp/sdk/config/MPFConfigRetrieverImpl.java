/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.config;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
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
        return redisWrapper.rxGetHashFieldValue(MESSAGE_SERVICE_CONFIG_TABLE, messageServiceFQN)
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
        return redisWrapper.rxGetHashFieldValue(MESSAGE_TOPIC_CONFIG_TABLE, messageTopicFQN)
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
        return redisWrapper.rxGetHashFieldValue(APP_MESSAGE_INFO_TABLE, appName)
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
}
