/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.rx;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.ActivityMessageUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;

/**
 * The class for reactive activity processor
 */
public class DnpActivityProcessorRx extends DnpBaseActivityProcessor implements DnpMessageProcessorRx {

    /**
     * The constructor method for DnpActivityProcessorRx
     *
     * @param builder                  - DnpMessageProcessorBuilder
     */
    public DnpActivityProcessorRx(DnpMessageProcessorBuilder builder) {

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
        return AnnotationProcessor.getAnnotation(activityMessageHandlerRx.getClass(), TLMessageHandler.class);
    }

    @Override
    protected Single<TLActivityMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();
        return verifyPolicy(moduleConfig, getName(), defaultLogger,
                mpfIntermidateMessage, mpfIntermidateMessage.getPayload())
                .flatMap(x -> Single.just(mpfIntermidateMessage.getContext())
                        .map(DnpContextRx.class::cast)
                        .onErrorResumeNext(ex ->
                                Single.error(new MPFInternalServerErrorException("Fail to get DnpContextRx", ex))))
                .flatMap(dnpContextRx -> {
                    Timer.Sample sample = Timer.start();
                    return Try.of(() -> activityMessageHandlerRx.processMessage(
                                            dnpContextRx, mpfContext, mpfIntermidateMessage.getPayload())
                                    .doOnEvent((ign, ex) -> sample.stop(createMessageHandlerTimer(
                                            mpfIntermidateMessage,
                                            MESSAGE_HANDLER_TYPE_ACTIVITY_TIMER_TAG_VALUE,
                                            MESSAGE_HANDLER_CODE_TYPE_RX_TIMER_TAG_VALUE))))
                            .getOrElseGet(err ->
                                    Single.error(new MessageProcessException(err.getMessage(), err)))
                            .flatMap(ActivityMessageUtils.handleActivityMessageReturn());
                });
    }

}
