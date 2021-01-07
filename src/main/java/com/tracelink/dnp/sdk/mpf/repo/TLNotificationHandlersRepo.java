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

    private TLNotificationHandlersRepo() {
    }

    String getRepositoryKey() {
        return MPF_NOTIFICATION_HANDLER_REPOSITORY_KEY;
    }

    /**
     * Get repository instance.
     *
     * @param vertx         Vertx object repository is stored in
     * @param contextLogger DEBUG ONLY
     * @return Global repository instance
     */
    public static TLNotificationHandlersRepo getInstance(Vertx vertx,
                                                         ContextLogger contextLogger) {
        TLNotificationHandlersRepo repository = vertx.getOrCreateContext().get(MPF_NOTIFICATION_HANDLER_REPOSITORY_KEY);
        if (contextLogger != null) {
            contextLogger
                    .info("SHARK 7N: Getting notification handler repo, current repo " + (repository == null
                            ? "does not exist" : "does exist with " + repository.getSize() + " handlers")
                            + ", Vertx context is " + vertx
                            .getOrCreateContext());
        }
        if (repository == null) {
            repository = new TLNotificationHandlersRepo();
            vertx.getOrCreateContext().put(MPF_NOTIFICATION_HANDLER_REPOSITORY_KEY, repository);
        }

        return repository;
    }

    /**
     * Add a notification message processor
     *
     * @param notificationProcessor - notification message processor
     * @param vertx                 DEBUG ONLY
     * @param contextLogger         DEBUG ONLY
     */
    public void addNotificationHandler(DnpBaseNotificationProcessor notificationProcessor, ContextLogger contextLogger,
                                       Vertx vertx) {
        contextLogger
                .info("SHARK 8N: Adding notification handler to repo, Vertx context is " + vertx.getOrCreateContext());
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
