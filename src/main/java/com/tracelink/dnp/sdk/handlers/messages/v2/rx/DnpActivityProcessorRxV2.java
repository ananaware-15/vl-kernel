/*
 * Copyright (C) 2021. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLActivityMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.response.TLActivityReturnV2;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseActivityProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.utils.functional.Try;

import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;

/**
 * The class for reactive activity processor
 * Created by itopping 22Dec2021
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
    protected <T extends TLObject> Single<TLActivityReturnV2> handleMessage(
            MPFIntermediateMessageV2 mpfIntermediateMessage, T payload) {
        return verifyPolicy(moduleConfig, getName(), defaultLogger, mpfIntermediateMessage,
                mpfIntermediateMessage.getDecodedPayload())
                .flatMap(x -> Single.just(mpfIntermediateMessage.getContext())
                        .map(DnpContextRx.class::cast)
                        .onErrorResumeNext(ex ->
                                Single.error(new MPFInternalServerErrorException("Fail to get DnpContextRx", ex))))
                .flatMap(dnpContextRx -> {
                    Timer.Sample sample = Timer.start();
                    return Try.of(() -> ((TLActivityMessageHandlerRxV2<T>) messageHandlerRx).processMessage(
                                            dnpContextRx, buildSingleMessage(mpfIntermediateMessage, payload))
                                    .doOnEvent((ign, ex) -> sample.stop(createMessageHandlerTimer(
                                            mpfIntermediateMessage,
                                            MESSAGE_HANDLER_TYPE_ACTIVITY_TIMER_TAG_VALUE,
                                            MESSAGE_HANDLER_CODE_TYPE_RX_TIMER_TAG_VALUE))))
                            .getOrElseGet(err -> Single.error(new MessageProcessException(err.getMessage(), err)))
                            .flatMap(response -> response == null
                                    ? Single.error(new MPFBadRequestException("TLActivityReturnV2 is empty"))
                                    : Single.just(response));
                });
    }
}