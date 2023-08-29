/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderProcessorV2;

import java.util.Optional;

/**
 * The singleton class to store all the decider message handler processor
 */
public class TLDeciderHandlersRepo extends TLMessageHandlersRepo {

    public TLDeciderHandlersRepo() {
    }

    /**
     * Add a v2 decider message processor
     *
     * @param deciderProcessor - decider message processor
     */
    public void addDeciderHandler(DnpBaseDeciderProcessorV2 deciderProcessor) {
        addMessageHandler(deciderProcessor);
    }

    /**
     * Remove a v2 decider message processor
     *
     * @param deciderProcessor - decider message processor
     */
    public void removeDeciderHandler(DnpBaseDeciderProcessorV2 deciderProcessor) {
        removeMessageHandler(deciderProcessor);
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
