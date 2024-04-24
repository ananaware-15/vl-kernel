/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;

import io.reactivex.Completable;
import io.reactivex.Single;


/**
 * The type Dnp transaction workflow processor rx.
 * @author jlamendola
 */
public class DnpTransactionWorkflowProcessorRx extends DnpDeciderProcessorRxV2 {

    /**
     * Constructor
     * @param builder Processor builder
     */
    public DnpTransactionWorkflowProcessorRx(DnpMessageProcessorV2Builder builder) {
        super(builder);
    }

    @Override
    public Completable register(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable.fromRunnable(() -> messageHandlerRegistry.getMessageFlowHandlers()
                        .addMessageFlowHandler(this));
    }
}