/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.v1.DnpBaseActivityProcessorV1;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseActivityProcessorV2;

import java.util.Optional;

/**
 * The singleton class to store all the activity message handler processor
 */
public class TLActivityHandlersRepo extends TLMessageHandlersRepo {

    public TLActivityHandlersRepo() {
    }

    /**
     * Add a v1 activity message processor
     *
     * @param activityHandlerProcessor - activity message processor
     */
    public void addActivityHandler(DnpBaseActivityProcessorV1 activityHandlerProcessor) {
        super.addMessageHandler(activityHandlerProcessor);
    }

    /**
     * Add a v2 activity message processor
     *
     * @param activityHandlerProcessor - v2 activity message processor
     */
    public void addActivityHandler(DnpBaseActivityProcessorV2 activityHandlerProcessor) {
        super.addMessageHandler(activityHandlerProcessor);
    }

    /**
     * Remove a v1 activity message processor
     *
     * @param activityHandlerProcessor - activity message processor
     */
    public void removeActivityHandler(DnpBaseActivityProcessorV1 activityHandlerProcessor) {
        super.removeMessageHandler(activityHandlerProcessor);
    }

    /**
     * Remove a v2 activity message processor
     *
     * @param activityHandlerProcessor - v2 activity message processor
     */
    public void removeActivityHandler(DnpBaseActivityProcessorV2 activityHandlerProcessor) {
        super.removeMessageHandler(activityHandlerProcessor);
    }

    /**
     * Get an activity message processor based on its FQN
     *
     * @param activityHandlerFQN - activity message handler FQN
     * @return Optional of DnpBaseActivityProcessor
     */
    public Optional<DnpBaseActivityProcessorV1> getActivityHandler(String activityHandlerFQN) {
        return super.getMessageHandler(activityHandlerFQN)
                .map(messageProcessor -> (DnpBaseActivityProcessorV1) messageProcessor);
    }

    /**
     * The method to add/update an activity message service with its messages types
     *
     * @param messageService - message service FQN
     * @param messageType    - message type FQN
     */
    public void addActivityMessageService(String messageService, String messageType) {
        super.addMessageService(messageService, messageType);
    }
}
