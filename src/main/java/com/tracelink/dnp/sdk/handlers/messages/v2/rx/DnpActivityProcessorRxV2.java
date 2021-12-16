/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseActivityProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
import com.tracelink.dnp.sdk.mpf.utils.ActivityMessageUtils;
import com.tracelink.dnp.utils.functional.Try;

import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;

/**
 * The class for reactive activity processor
 */
public class DnpActivityProcessorRxV2 extends DnpBaseActivityProcessorV2 implements DnpMessageProcessorRxV2 {

    /**
     * The constructor method for DnpActivityProcessorRx
     *
     * @param builder - DnpMessageProcessorBuilder
     */
    public DnpActivityProcessorRxV2(DnpMessageProcessorV2Builder builder) {

        super(builder);
        initMessageServiceAndType();
    }

    @Override
    public DnpContextBuilder.BuilderType getBuilderType() {
        return BUILDER_TYPE;
    }

    /**
     * Get annotations for reactive active handler
     *
     * @return Try of TLMessageHandler
     */
    @Override
    protected Try<TLMessageHandler> getAnnotationInformation() {
        return AnnotationProcessor.getAnnotation(messageHandlerRx.getClass(), TLMessageHandler.class);
    }

    @Override
    protected Single<TLActivityMessageReturnSuccess> handleMessage(MPFIntermediateMessageV1 mpfIntermediateMessage) {
        MPFContext mpfContext = mpfIntermediateMessage.getMpfContext();
        return verifyPolicy(moduleConfig, getName(), defaultLogger,
        mpfIntermediateMessage, mpfIntermediateMessage.getPayload())
                .flatMap(x -> Single.just(mpfIntermediateMessage.getContext())
                .map(DnpContextRx.class::cast)
                .onErrorResumeNext(ex ->
                        Single.error(new MPFInternalServerErrorException("Fail to get DnpContextRx", ex))))
                .flatMap(dnpContextRx -> {
                    Timer.Sample sample = Timer.start();
                    return Try.of(() -> messageHandlerRx.processMessage(//TODO TLNK-39500 update me
//                                            dnpContextRx, mpfContext, mpfIntermediateMessage.getPayload())
                                            dnpContextRx, new SingleMessageImpl<GenericTLObject>())
                                    .doOnEvent((ign, ex) -> sample.stop(createMessageHandlerTimer(
                                            mpfIntermediateMessage,
                                            MESSAGE_HANDLER_TYPE_ACTIVITY_TIMER_TAG_VALUE,
                                            MESSAGE_HANDLER_CODE_TYPE_RX_TIMER_TAG_VALUE))))
                            .getOrElseGet(err ->
                                    Single.error(new MessageProcessException(err.getMessage(), err)))
                            .flatMap(ActivityMessageUtils.handleActivityMessageReturn());
                });
    }

}
