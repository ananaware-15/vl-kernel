/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpTransactionWorkflowProcessorRx;

import java.util.Optional;

/**
 * The singleton class to store all the MessageFlow handler processors
 */
public class TLMessageFlowHandlersRepo extends TLMessageHandlersRepo {

    public TLMessageFlowHandlersRepo() {
    }

    @Override
    protected synchronized void addMessageHandler(TLMessageProcessor messageProcessor) {
        delegate.put(messageProcessor.getFQN(), messageProcessor);
    }

    /**
     * Add a MessageFlow processor
     *
     * @param messageFlowProcessorV2 - MessageFlow processor
     */
    public void addMessageFlowHandler(DnpTransactionWorkflowProcessorRx messageFlowProcessorV2) {
        super.addMessageHandler(messageFlowProcessorV2);
    }

    /**
     * Remove a MessageFlow processor
     *
     * @param messageFlowProcessorV2 - MessageFlow processor
     */
    public void removeMessageFlowHandler(DnpTransactionWorkflowProcessorRx messageFlowProcessorV2) {
        super.removeMessageHandler(messageFlowProcessorV2);
    }

    /**
     * Get a MessageFlow processor based on its FQN
     *
     * @param messageFlowHandlerFQN - MessageFlow handler FQN
     * @return Optional of DnpMessageFlowProcessor
     */
    public Optional<DnpTransactionWorkflowProcessorRx> getMessageFlowHandler(String messageFlowHandlerFQN) {
        return super.getMessageHandler(messageFlowHandlerFQN)
                .map(messageProcessor -> (DnpTransactionWorkflowProcessorRx) messageProcessor);
    }
}
