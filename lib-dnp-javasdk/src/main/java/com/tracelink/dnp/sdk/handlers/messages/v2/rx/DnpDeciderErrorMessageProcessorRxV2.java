/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MPFMessage;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.EnvironmentManagerMpfErrorPayloadV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.handlers.messages.v2.error.TLDefaultMpfErrorHandler;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_HANDLER_CODE_TYPE_RX_TAG;

/**
 * The class for reactive error message processor
 * Created by Alex Stucki 01APR20222
 */
public class DnpDeciderErrorMessageProcessorRxV2 extends DnpBaseDeciderErrorMessageProcessorV2
        implements DnpMessageProcessorRxV2 {

    /**
     * The constructor method for DnpDeciderErrorMessageProcessorRxV2
     *
     * @param builder - DnpMessageProcessorBuilder
     */
    public DnpDeciderErrorMessageProcessorRxV2(DnpMessageProcessorV2Builder builder) {

        super(builder);
        initMessageServiceAndType();
    }

    @Override
    public DnpContextBuilder.BuilderType getBuilderType() {
        return BUILDER_TYPE;
    }

    @Override
    protected <T extends TLObject> Single<TLDeciderReturnV2> handleMessage(
            MPFIntermediateMessageV2 mpfIntermediateMessage, T payload) {
        return verifyPolicy(moduleConfig, getName(),
                mpfIntermediateMessage.getContextLogger(), mpfIntermediateMessage,
                mpfIntermediateMessage.getDecodedPayload())
                .flatMap(x -> Single.just(mpfIntermediateMessage.getContext())
                        .map(DnpContextRx.class::cast)
                        .onErrorResumeNext(ex ->
                                Single.error(new MPFInternalServerErrorException("Fail to get DnpContextRx", ex))))
                .flatMap(dnpContextRx -> {
                    Timer.Sample sample = Timer.start();
                    return Try.of(() -> {
                        SingleMessage<T> singleMessage = buildSingleMessage(mpfIntermediateMessage, payload);
                        TLErrorMessageHandlerRxV2<MPFMessage<T>> errorHandler =
                                (TLErrorMessageHandlerRxV2<MPFMessage<T>>) messageHandlerRx;
                        return errorHandler.preProcessErrorMessage(dnpContextRx, singleMessage)
                                .onErrorComplete(err -> {
                                    dnpContextRx.log().error("Error during preProcessErrorMessage(). "
                                            + "This error will be ignored", err);
                                    return true;
                                }).andThen(Single.defer(() -> {
                                    if (errorHandler.useDefaultRetry(dnpContextRx, singleMessage)) {
                                        return new TLDefaultMpfErrorHandler(errorHandler)
                                                .processMessage(dnpContextRx,
                                                    (SingleMessage<EnvironmentManagerMpfErrorPayloadV2>) singleMessage)
                                                .onErrorResumeNext(err -> {
                                                    dnpContextRx.log().error("Default error handler returned an "
                                                            + "error. Passing control to custom error handler", err);
                                                    return errorHandler.processMessage(dnpContextRx, singleMessage);
                                                });
                                    } else {
                                        return errorHandler.processMessage(dnpContextRx, singleMessage);
                                    }
                                })).doOnEvent((ign, ex) -> sample.stop(createMessageHandlerTimer(
                                        mpfIntermediateMessage,
                                        MESSAGE_HANDLER_TYPE_ERROR_TIMER_TAG_VALUE,
                                        MESSAGE_HANDLER_CODE_TYPE_RX_TAG)));
                    })
                    .getOrElseGet(Single::error)
                    .flatMap(response -> response == null
                            ? Single.error(new MPFBadRequestException("TL Decider Error return is empty"))
                            : Single.just(response));
                });
    }
}