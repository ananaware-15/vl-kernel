/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseDeciderProcessor;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The singleton class to store all the decider message handler processor
 *
 */
public class TLDecidersRepo extends TLMessageHandlersRepo {

    private TLDecidersRepo() {}

    private static class TLDecidersRepoHelper {
        private static final TLDecidersRepo INSTANCE = new TLDecidersRepo();
    }

    public static TLDecidersRepo getInstance() {
        return TLDecidersRepoHelper.INSTANCE;
    }

    /**
     * Add a decider message processor
     * @param deciderProcessor  - decider message processor
     */
    public void addDecider(DnpBaseDeciderProcessor deciderProcessor) {
        super.addMessageHandler(deciderProcessor);
    }

    /**
     * Remove a decider message processor
     * @param deciderProcessor  - decider message processor
     */
    public void removeDecider(DnpBaseDeciderProcessor deciderProcessor) {
        super.removeMessageHandler(deciderProcessor);
    }

    /**
     * Get a decider message processor based on its FQN
     * @param deciderFQN        - decider FQN
     * @return Optional of DnpBaseActivityProcessor
     */
    public Optional<DnpBaseDeciderProcessor> getDecider(String deciderFQN) {
        return super.getMessageHandler(deciderFQN)
                .map(messageProcessor -> (DnpBaseDeciderProcessor)messageProcessor);
    }

    /**
     * The method to add/update a decider message service with its messages types
     * @param messageService    - message service FQN
     * @param messageType       - message type FQN
     */
    public void addDeciderMessageService(String messageService, String messageType) {
        super.addMessageService(messageService, messageType);
    }
}
