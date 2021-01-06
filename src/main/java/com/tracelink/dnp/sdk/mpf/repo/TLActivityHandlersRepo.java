/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseActivityProcessor;

import java.util.Optional;

import io.vertx.reactivex.core.Vertx;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.MPF_ACTIVITY_HANDLER_REPOSITORY_KEY;

/**
 * The singleton class to store all the activity message handler processor
 */
public class TLActivityHandlersRepo extends TLMessageHandlersRepo {

    private TLActivityHandlersRepo() {
    }

    String getRepositoryKey() {
        return MPF_ACTIVITY_HANDLER_REPOSITORY_KEY;
    }

    /**
     * Get repository instance.
     *
     * @param vertx Vertx object repository is stored in
     * @return Global repository instance
     */
    public static TLActivityHandlersRepo getInstance(Vertx vertx) {
        TLActivityHandlersRepo repository = vertx.getOrCreateContext().get(MPF_ACTIVITY_HANDLER_REPOSITORY_KEY);
        if (repository == null) {
            repository = new TLActivityHandlersRepo();
            vertx.getOrCreateContext().put(MPF_ACTIVITY_HANDLER_REPOSITORY_KEY, repository);
        }

        return repository;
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
}
