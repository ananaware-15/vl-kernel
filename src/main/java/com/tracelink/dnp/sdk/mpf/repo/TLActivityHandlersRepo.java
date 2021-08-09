/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseActivityProcessor;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

/**
 * The singleton class to store all the activity message handler processor
 */
public class TLActivityHandlersRepo extends TLMessageHandlersRepo {

    public TLActivityHandlersRepo() {
    }

    /**
     * Add an activity message processor
     *
     * @param activityHandlerProcessor - activity message processor
     */
    public void addActivityHandler(DnpBaseActivityProcessor activityHandlerProcessor) {
        super.addMessageHandler(activityHandlerProcessor);
    }

    /**
     * Remove an activity message processor
     *
     * @param activityHandlerProcessor - activity message processor
     */
    public void removeActivityHandler(DnpBaseActivityProcessor activityHandlerProcessor) {
        super.removeMessageHandler(activityHandlerProcessor);
    }

    /**
     * Get an activity message processor based on its FQN
     *
     * @param activityHandlerFQN - activity message handler FQN
     * @return Optional of DnpBaseActivityProcessor
     */
    public Optional<DnpBaseActivityProcessor> getActivityHandler(String activityHandlerFQN) {
        return super.getMessageHandler(activityHandlerFQN)
                .map(messageProcessor -> (DnpBaseActivityProcessor) messageProcessor);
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

    /**
     * Get all activity message services
     *
     * @return message service set for activity handlers
     */
    public Set<String> getAllActivityMessageServices() {
        Set<String> foundMessageServices = new HashSet<>();
        messageServices.forEach((messageService, messageTypeSet) -> foundMessageServices.add(messageService));
        return foundMessageServices;
    }
}
