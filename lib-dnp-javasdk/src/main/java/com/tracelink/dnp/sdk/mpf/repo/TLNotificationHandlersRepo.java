/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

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
     * Add a v2 notification message processor
     *
     * @param notificationProcessor - notification message processor
     */
    public void addNotificationHandler(DnpBaseNotificationProcessorV2 notificationProcessor) {
        super.addMessageHandler(notificationProcessor);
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
