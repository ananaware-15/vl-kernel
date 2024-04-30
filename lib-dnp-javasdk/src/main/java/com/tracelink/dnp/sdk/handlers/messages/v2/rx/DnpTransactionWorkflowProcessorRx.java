/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;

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
        return Completable.fromRunnable(() -> messageHandlerRegistry.getTransactionWorkflowHandlers()
                        .addTransactionWorkflowHandler(this));
    }

    @Override
    protected Single<MPFIntermediateMessageV2> buildTlContext(
            DnpContextBuilder.BuilderType type, MPFIntermediateMessageV2 mpfIntermediateMessage) {
        return super.buildTlContext(type, mpfIntermediateMessage, S3ClientOwner.TRACELINK_TWF);
    }
}