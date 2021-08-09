/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseDeciderProcessor;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

/**
 * The singleton class to store all the decider message handler processor
 */
public class TLDecidersRepo extends TLMessageHandlersRepo {

    public TLDecidersRepo() {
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

    /**
     * Get all decider message services
     *
     * @return message service set for decider handlers
     */
    public Set<String> getAllDeciderMessageServices() {
        Set<String> foundMessageServices = new HashSet<>();
        messageServices.forEach((messageService, messageTypeSet) -> foundMessageServices.add(messageService));
        return foundMessageServices;
    }
}
