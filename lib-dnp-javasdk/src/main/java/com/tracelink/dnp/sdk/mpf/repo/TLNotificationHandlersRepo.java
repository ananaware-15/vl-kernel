/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.v1.DnpBaseNotificationProcessorV1;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseNotificationProcessorV2;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

/**
 * The singleton class to store all the notification message handler processor
 */
public class TLNotificationHandlersRepo extends TLMessageHandlersRepo {

    public TLNotificationHandlersRepo() {
    }

    /**
     * Add a v1 notification message processor
     *
     * @param notificationProcessor - notification message processor
     */
    public void addNotificationHandler(DnpBaseNotificationProcessorV1 notificationProcessor) {
        super.addMessageHandler(notificationProcessor);
    }

    /**
     * Add a v2 notification message processor
     *
     * @param notificationProcessor - notification message processor
     */
    public void addNotificationHandler(DnpBaseNotificationProcessorV2 notificationProcessor) {
        super.addMessageHandler(notificationProcessor);
    }

    /**
     * Remove a v1 notification message processor
     *
     * @param notificationProcessor - notification message processor
     */
    public void removeNotificationHandler(DnpBaseNotificationProcessorV1 notificationProcessor) {
        super.removeMessageHandler(notificationProcessor);
    }

    /**
     * Remove a v2 notification message processor
     *
     * @param notificationProcessor - notification message processor
     */
    public void removeNotificationHandler(DnpBaseNotificationProcessorV2 notificationProcessor) {
        super.removeMessageHandler(notificationProcessor);
    }

    /**
     * Get a notification message processor based on its FQN
     *
     * @param notificationHandlerFQN - notification message handler FQN
     * @return Optional of DnpBaseNotificationProcessor
     */
    public Optional<DnpBaseNotificationProcessorV1> getNotificationHandler(String notificationHandlerFQN) {
        return super.getMessageHandler(notificationHandlerFQN)
                .map(messageProcessor -> (DnpBaseNotificationProcessorV1) messageProcessor);
    }

    /**
     * Get notification message services for a given message type
     *
     * @param messageType - message type FQN
     * @return message service set
     */
    public Set<String> getNotificationMessageServicesForMessageType(String messageType) {
        Set<String> foundMessageServices = new HashSet<>();
        messageServices.forEach((messageService, messageTypeSet) -> {
            if (messageTypeSet.contains(messageType)) {
                foundMessageServices.add(messageService);
            }
        });
        return foundMessageServices;
    }

    /**
     * The method to add/update a notification message service with its notification messages types
     *
     * @param messageService - message service FQN
     * @param messageType    - message type FQN
     */
    public void addNotificationMessageService(String messageService, String messageType) {
        super.addMessageService(messageService, messageType);
    }
}
