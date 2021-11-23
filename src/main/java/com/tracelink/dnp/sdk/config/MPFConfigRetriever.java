/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.config;

import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.AppMessageInfo;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.MessageService;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev1.MessageTopic;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev2.MessageType;
import io.reactivex.Single;

/**
 * The interface for MPF config retriever
 *
 */
public interface MPFConfigRetriever {

    Single<MessageType> getConfigForMessageType(String messageTypeFQN);

    Single<MessageService> getConfigForMessageService(String messageServiceFQN);

    Single<MessageTopic> getConfigForMessageTopic(String messageTopicFQN);

    Single<AppMessageInfo> getConfigForAppMesssageInfo(String appName);

    Single<String> getKafkaBootstrapServerAddress();
}
