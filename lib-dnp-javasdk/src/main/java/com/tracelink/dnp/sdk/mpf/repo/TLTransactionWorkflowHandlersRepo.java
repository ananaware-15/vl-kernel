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
 * The singleton class to store all the Transaction Workflow handler processors
 */
public class TLTransactionWorkflowHandlersRepo extends TLMessageHandlersRepo {

    public TLTransactionWorkflowHandlersRepo() {
    }

    @Override
    protected synchronized void addMessageHandler(TLMessageProcessor messageProcessor) {
        delegate.put(messageProcessor.getFQN(), messageProcessor);
    }

    /**
     * Add a Transaction Workflow processor
     *
     * @param transactionWorkflowProcessorV2 - Transaction Workflow processor
     */
    public void addTransactionWorkflowHandler(DnpTransactionWorkflowProcessorRx transactionWorkflowProcessorV2) {
        super.addMessageHandler(transactionWorkflowProcessorV2);
    }

    /**
     * Remove a Transaction Workflow processor
     *
     * @param transactionWorkflowProcessorV2 - Transaction Workflow processor
     */
    public void removeTransactionWorkflowHandler(DnpTransactionWorkflowProcessorRx transactionWorkflowProcessorV2) {
        super.removeMessageHandler(transactionWorkflowProcessorV2);
    }

    /**
     * Get a Transaction Workflow processor based on its FQN
     *
     * @param transactionWorkflowHandlerFQN - Transaction workflow handler FQN
     * @return Optional of DnpTransactionWorkflowProcessorRx
     */
    public Optional<DnpTransactionWorkflowProcessorRx> getTransactionWorkflowHandler(
            String transactionWorkflowHandlerFQN) {
        return super.getMessageHandler(transactionWorkflowHandlerFQN)
                .map(messageProcessor -> (DnpTransactionWorkflowProcessorRx) messageProcessor);
    }
}
