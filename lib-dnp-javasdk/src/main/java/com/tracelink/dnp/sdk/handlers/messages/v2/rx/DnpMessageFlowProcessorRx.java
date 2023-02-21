/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;

import io.reactivex.Completable;


/**
 * The type Dnp message flow processor rx.
 * @author jlamendola
 */
public class DnpMessageFlowProcessorRx extends DnpDeciderProcessorRxV2 {

    /**
     * Constructor
     * @param builder Processor builder
     */
    public DnpMessageFlowProcessorRx(DnpMessageProcessorV2Builder builder) {
        super(builder);
    }

    @Override
    public Completable register(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable.fromRunnable(() -> messageHandlerRegistry.getMessageFlowHandlers()
                        .addMessageFlowHandler(this));
    }
}