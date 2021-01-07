/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseNotificationProcessor;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

import io.vertx.reactivex.core.Vertx;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.MPF_NOTIFICATION_HANDLER_REPOSITORY_KEY;

/**
 * The singleton class to store all the notification message handler processor
 */
public class TLNotificationHandlersRepo extends TLMessageHandlersRepo {

    public TLNotificationHandlersRepo() {
    }

    /**
     * Add a notification message processor
     *
     * @param notificationProcessor - notification message processor
     */
    public void addNotificationHandler(DnpBaseNotificationProcessor notificationProcessor) {
        super.addMessageHandler(notificationProcessor);
    }

    /**
     * Remove a notification message processor
     *
     * @param notificationProcessor - notification message processor
     */
    public void removeNotificationHandler(DnpBaseNotificationProcessor notificationProcessor) {
        super.removeMessageHandler(notificationProcessor);
    }

    /**
     * Get a notification message processor based on its FQN
     *
     * @param notificationHandlerFQN - notification message handler FQN
     * @return Optional of DnpBaseNotificationProcessor
     */
    public Optional<DnpBaseNotificationProcessor> getNotificationHandler(String notificationHandlerFQN) {
        return super.getMessageHandler(notificationHandlerFQN)
                .map(messageProcessor -> (DnpBaseNotificationProcessor) messageProcessor);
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
