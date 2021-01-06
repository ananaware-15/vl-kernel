/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseDeciderProcessor;

import java.util.Optional;

import io.vertx.reactivex.core.Vertx;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.MPF_DECIDER_HANDLER_REPOSITORY_KEY;

/**
 * The singleton class to store all the decider message handler processor
 */
public class TLDecidersRepo extends TLMessageHandlersRepo {

    TLDecidersRepo() {
    }

    String getRepositoryKey() {
        return MPF_DECIDER_HANDLER_REPOSITORY_KEY;
    }

    /**
     * Get repository instance.
     *
     * @param vertx Vertx object repository is stored in
     * @return Global repository instance
     */
    public static synchronized TLDecidersRepo getInstance(Vertx vertx) {
        TLDecidersRepo repository = vertx.getOrCreateContext().get(MPF_DECIDER_HANDLER_REPOSITORY_KEY);
        if (repository == null) {
            repository = new TLDecidersRepo();
            vertx.getOrCreateContext().put(MPF_DECIDER_HANDLER_REPOSITORY_KEY, repository);
        }

        return repository;
    }

    /**
     * Add a decider message processor
     *
     * @param deciderProcessor - decider message processor
     */
    public void addDecider(DnpBaseDeciderProcessor deciderProcessor) {
        addMessageHandler(deciderProcessor);
    }

    /**
     * Remove a decider message processor
     *
     * @param deciderProcessor - decider message processor
     */
    public void removeDecider(DnpBaseDeciderProcessor deciderProcessor) {
        removeMessageHandler(deciderProcessor);
    }

    /**
     * Get a decider message processor based on its FQN
     *
     * @param deciderFQN - decider FQN
     * @return Optional of DnpBaseActivityProcessor
     */
    public Optional<DnpBaseDeciderProcessor> getDecider(String deciderFQN) {
        return super.getMessageHandler(deciderFQN)
                .map(messageProcessor -> (DnpBaseDeciderProcessor) messageProcessor);
    }

    /**
     * The method to add/update a decider message service with its messages types
     *
     * @param messageService - message service FQN
     * @param messageType    - message type FQN
     */
    public void addDeciderMessageService(String messageService, String messageType) {
        addMessageService(messageService, messageType);
    }
}
