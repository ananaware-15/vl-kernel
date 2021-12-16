/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.v1.rx;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpBaseDeciderProcessorV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;

/**
 * The class for reactive decider processor
 */
public class DnpDeciderProcessorRxV1 extends DnpBaseDeciderProcessorV1 implements DnpMessageProcessorRxV1 {

    /**
     * The constructor method for DnpDeciderProcessorRx
     *
     * @param builder   - DnpMessageProcessorBuilder
     */
    public DnpDeciderProcessorRxV1(DnpMessageProcessorV1Builder builder) {

        super(builder);
        initMessageServiceAndType();

    }

    @Override
    public DnpContextBuilder.BuilderType getBuilderType() {
        return BUILDER_TYPE;
    }

    /**
     * Get annotation for non-reactive decider handler
     *
     * @return Try of TLMessageHandler
     */
    @Override
    protected Try<TLMessageHandler> getAnnotationInformation() {
        return AnnotationProcessor.getAnnotation(deciderMessageHandlerRx.getClass(), TLMessageHandler.class);
    }

    @Override
    protected Single<TLDeciderMessageReturnSuccess> handleMessage(MPFIntermediateMessageV1 mpfIntermediateMessage) {
        MPFContext mpfContext = mpfIntermediateMessage.getMpfContext();
        return verifyPolicy(moduleConfig, getName(), defaultLogger,
                mpfIntermediateMessage, mpfIntermediateMessage.getPayload())
                .flatMap(x -> Single.just(mpfIntermediateMessage.getContext())
                        .map(DnpContextRx.class::cast)
                        .onErrorResumeNext(ex ->
                                Single.error(new MPFInternalServerErrorException("Fail to get DnpContextRx", ex))))
                .flatMap(dnpContextRx -> {
                    Timer.Sample sample = Timer.start();
                    return Try.of(() -> deciderMessageHandlerRx
                                    .processMessage(dnpContextRx, mpfContext, mpfIntermediateMessage.getPayload())
                                    .doOnEvent((ign, ex) -> sample.stop(createMessageHandlerTimer(
                                            mpfIntermediateMessage,
                                            MESSAGE_HANDLER_TYPE_DECIDER_TIMER_TAG_VALUE,
                                            MESSAGE_HANDLER_CODE_TYPE_RX_TIMER_TAG_VALUE))))
                            .getOrElseGet(err -> Single.error(new MessageProcessException(err.getMessage(), err)))
                            .flatMap(DeciderMessageUtils.handleDeciderMessageReturn());
                });
    }


}
