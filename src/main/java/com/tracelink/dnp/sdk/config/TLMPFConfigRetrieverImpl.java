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
import com.tracelink.dnp.sdk.redis.AbstractRedisWrapper;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.redisclient.api.TLRedisClient;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

public class TLMPFConfigRetrieverImpl extends AbstractRedisWrapper implements TLMPFConfigRetriever{

    private static final String MESSAGE_TYPE_CONFIG_TABLE = "MESSAGE_TYPES_TABLE";
    private static final String MESSAGE_SERVICE_CONFIG_TABLE = "MESSAGE_SERVICES_TABLE";
    private static final String MESSAGE_TOPIC_CONFIG_TABLE = "MESSAGE_TOPICS_TABLE";
    private static final String APP_MESSAGE_INFO_TABLE = "APP_MESSAGE_INFO_TABLE";


    private ContextLogger contextLogger;


    /**
     * The constructure for TLMPFConfigRetrieverImpl
     * @param redisServerAddr   - redis server address
     * @param redisServerPort   - redis server port
     * @param vertx             - vertx
     * @param contextLogger     - contextLogger
     */
    public TLMPFConfigRetrieverImpl(String redisServerAddr, int redisServerPort,
                                    Vertx vertx, ContextLogger contextLogger) {
        super(redisServerAddr, redisServerPort, vertx);
        this.contextLogger = contextLogger;
    }

    @Override
    public Single<MessageType> getConfigForMessageType(String messageTypeFQN) {
        return super.rxGetHashFieldValue(MESSAGE_TYPE_CONFIG_TABLE, messageTypeFQN)
                .doOnError(err -> contextLogger.error("Fail to get message type config for {}", messageTypeFQN, err))
                .flatMap(messageType -> Json.decodeValue(messageType, MessageType.class)
                        .toSingle());
    }

    @Override
    public Single<MessageService> getConfigForMessageService(String messageServiceFQN) {
        return super.rxGetHashFieldValue(MESSAGE_SERVICE_CONFIG_TABLE, messageServiceFQN)
                .doOnError(err -> contextLogger.error("Fail to get message service config for {}", messageServiceFQN, err))
                .flatMap(messageService -> Json.decodeValue(messageService, MessageService.class)
                        .toSingle());
    }

    @Override
    public Single<MessageTopic> getConfigForMessageTopic(String messageTopicFQN) {
        return super.rxGetHashFieldValue(MESSAGE_TOPIC_CONFIG_TABLE, messageTopicFQN)
                .doOnError(err -> contextLogger.error("Fail to get message topic config for {}", messageTopicFQN, err))
                .flatMap(messageTopic -> Json.decodeValue(messageTopic, MessageTopic.class)
                        .toSingle());
    }

    @Override
    public Single<AppMessageInfo> getConfigForAppMesssageInfo(String appName) {
        return super.rxGetHashFieldValue(APP_MESSAGE_INFO_TABLE, appName)
                .doOnError(err -> contextLogger.error("Fail to get app message config for {}", appName, err))
                .flatMap(appMessageInfo -> Json.decodeValue(appMessageInfo, AppMessageInfo.class)
                        .toSingle());
    }
}
