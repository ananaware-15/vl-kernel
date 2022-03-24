/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseErrorProcessorRxV2;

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
     * @param errorMessageProcessor - error message processor
     */
    public void addErrorHandler(DnpBaseErrorProcessorRxV2 errorMessageProcessor) {
        super.addMessageHandler(errorMessageProcessor);
    }

    /**
     * Remove a v2 error message processor
     *
     * @param errorProcessor - error message processor
     */
    public void removeErrorHandler(DnpBaseErrorProcessorRxV2 errorProcessor) {
        super.removeMessageHandler(errorProcessor);
    }

    /**
     * Get a error message processor based on its FQN
     *
     * @param errorHandlerFQN - error message handler FQN
     * @return Optional of DnpBaseerrorProcessor
     */
    public Optional<DnpBaseErrorProcessorRxV2> getErrorHandler(String errorHandlerFQN) {
        return super.getMessageHandler(errorHandlerFQN)
                .map(messageProcessor -> (DnpBaseErrorProcessorRxV2) messageProcessor);
    }
}
