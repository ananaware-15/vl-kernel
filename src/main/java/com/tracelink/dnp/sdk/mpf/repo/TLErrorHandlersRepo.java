/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2;

import java.util.Optional;

/**
 * The singleton class to store all the error message handler processors
 */
public class TLErrorHandlersRepo extends TLMessageHandlersRepo {

    public TLErrorHandlersRepo() {
    }

    @Override
    protected synchronized void addMessageHandler(TLMessageProcessor messageProcessor) {
        delegate.put(messageProcessor.getFQN(), messageProcessor);
    }

    /**
     * Add a error message processor
     *
     * @param errorMessageProcessorV2 - error message processor
     */
    public void addErrorHandler(DnpBaseDeciderErrorMessageProcessorV2 errorMessageProcessorV2) {
        super.addMessageHandler(errorMessageProcessorV2);
    }

    /**
     * Remove a v2 error message processor
     *
     * @param errorMessageProcessorV2 - error message processor
     */
    public void removeErrorHandler(DnpBaseDeciderErrorMessageProcessorV2 errorMessageProcessorV2) {
        super.removeMessageHandler(errorMessageProcessorV2);
    }

    /**
     * Get a error message processor based on its FQN
     *
     * @param errorHandlerFQN - error message handler FQN
     * @return Optional of DnpBaseerrorProcessor
     */
    public Optional<DnpBaseDeciderErrorMessageProcessorV2> getErrorHandler(String errorHandlerFQN) {
        return super.getMessageHandler(errorHandlerFQN)
                .map(messageProcessor -> (DnpBaseDeciderErrorMessageProcessorV2) messageProcessor);
    }
}
