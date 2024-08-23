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
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;

import java.util.Objects;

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
                    SingleMessage<T> singleMessage = buildSingleMessage(mpfIntermediateMessage, payload);
                    TLErrorMessageHandlerRxV2<MPFMessage<T>> errorHandler =
                            (TLErrorMessageHandlerRxV2<MPFMessage<T>>) messageHandlerRx;
                    return MessageUtils.getSingleErrorMessage(singleMessage, mpfIntermediateMessage)
                            .flatMap(singleErrorMessage -> preProcessErrorMessage(dnpContextRx, singleMessage,
                                    errorHandler)
                                    .andThen(Single.defer(() -> handleErrorMessage(dnpContextRx, singleErrorMessage,
                                            errorHandler, singleMessage)
                                            .doOnError(err -> {
                                                if (!singleMessage.getPayloadWrapper().hasCaller()) {
                                                    dnpContextRx.log().error("Error was returned from error handler"
                                                            + " but the message has no caller and will be sent to the "
                                                            + "DLQ. The error needs to be handled at this message "
                                                            + "service", err);
                                                }
                                            }))))
                            .doOnEvent((ign, ex) -> sample.stop(createMessageHandlerTimer(
                                    mpfIntermediateMessage,
                                    MESSAGE_HANDLER_TYPE_ERROR_TIMER_TAG_VALUE,
                                    MESSAGE_HANDLER_CODE_TYPE_RX_TAG)));

                }).flatMap(response -> Objects.isNull(response)
                        ? Single.error(new MPFBadRequestException("TL Decider Error return is empty"))
                        : Single.just(response));
    }

    /**
     * Determine if default error handling logic should be applied before custom. If default will be used, call the
     * default logic and then call the custom logic if needed. If default will not be used, call custom functionality
     * (or default in case where there is no custom error handler defined.)
     *
     * @param dnpContextRx          Context
     * @param singleErrorMessage    SingleMessage of error payload
     * @param errorHandler          Instance of error handler
     * @param singleMessage         Generic SingleMessage
     * @return  TLDeciderReturnV2 from error handler
     */
    private <T extends TLObject> Single<TLDeciderReturnV2> handleErrorMessage(
            DnpContextRx dnpContextRx,
            SingleMessage<EnvironmentManagerMpfErrorPayloadV2> singleErrorMessage,
            TLErrorMessageHandlerRxV2<MPFMessage<T>> errorHandler,
            SingleMessage<T> singleMessage) {
        if (errorHandler.useDefaultRetry(dnpContextRx, singleMessage)) {
            String timerName = errorHandler.createTimerName(singleMessage);
            boolean linearBackoffConfig = (boolean)moduleContext.getConfigMap()
                    .getOrDefault(USE_LINEAR_BACKOFF, DEFAULT_USE_LINEAR_BACKOFF);
            int maxBackoffInSeconds = (int) moduleContext.getConfigMap()
                    .getOrDefault(MAX_BACKOFF_IN_SECONDS, DEFAULT_MAX_BACKOFF_IN_SECONDS);
            long waitInterval;
            if (linearBackoffConfig) {
                waitInterval = errorHandler.calculateWaitIntervalSecs(singleMessage,
                        singleErrorMessage.getPayload().getData().getCurrentRetryCount(),
                        singleMessage.getPayloadWrapper().getRetryConfiguration().getParkBackOffInSeconds());
            } else {
                waitInterval = errorHandler.calculateFibWaitIntervalSecs(singleMessage, singleErrorMessage
                        .getPayload().getData().getCurrentRetryCount(), singleMessage.getPayloadWrapper()
                        .getRetryConfiguration().getParkBackOffInSeconds());
                if (waitInterval > maxBackoffInSeconds) {
                    waitInterval = maxBackoffInSeconds;
                }
            }
            return new TLDefaultMpfErrorHandler(timerName, waitInterval)
                    .processMessage(dnpContextRx, singleErrorMessage)
                    .onErrorResumeNext(err -> {
                        dnpContextRx.log().error("Default error handler returned an error. Passing control to "
                                + "custom error handler", err);
                        return errorHandler.processMessage(dnpContextRx, singleMessage);
                    });
        } else {
            return errorHandler.processMessage(dnpContextRx, singleMessage);
        }
    }

    /**
     * Call the defined preProcessErrorMessage() for the error handler.
     *
     * @param contextRx         Context
     * @param singleMessage     SingleMessage containing error payload
     * @param errorHandler      Instance of error handler
     * @return  Completable
     */
    private <T extends MPFMessage> Completable preProcessErrorMessage(DnpContextRx contextRx,
                                               T singleMessage,
                                               TLErrorMessageHandlerRxV2 errorHandler) {
        return errorHandler.preProcessErrorMessage(contextRx, singleMessage)
                .onErrorComplete(err -> {
                    contextRx.log().error("Error during preProcessErrorMessage(). This error will be ignored", err);
                    return true;
                });
    }
}