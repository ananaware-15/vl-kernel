/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseActivityProcessorV2;

import java.util.Optional;

/**
 * The singleton class to store all the activity message handler processor
 */
public class TLActivityHandlersRepo extends TLMessageHandlersRepo {

    public TLActivityHandlersRepo() {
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
     * Remove a v2 activity message processor
     *
     * @param activityHandlerProcessor - v2 activity message processor
     */
    public void removeActivityHandler(DnpBaseActivityProcessorV2 activityHandlerProcessor) {
        super.removeMessageHandler(activityHandlerProcessor);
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
