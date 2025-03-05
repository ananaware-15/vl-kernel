/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.js;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.EnvironmentManagerMpfErrorPayloadV2;
import com.tracelink.dnp.polyglot.ApplicationEntity;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.handlers.JavaScriptHandlerEntity;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.handlers.messages.v2.error.TLDefaultMpfErrorHandler;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.MPFMessageJs;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImplJs;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;

import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_HANDLER_CODE_TYPE_JS_TAG;

/**
 * The class for V2 Javascript decider error processor
 * Created by Astucki 14Mar2022
 */
public class DnpDeciderErrorMessageMessageProcessorJsV2 extends DnpBaseDeciderErrorMessageProcessorV2
        implements DnpMessageProcessorJsV2 {

    // JavaScript use default retry function name
    private static final String USE_DEFAULT_FUNCTION = "useDefaultRetry";

    // JavaScript pre-processing function name
    private static final String PRE_PROCESS_FUNCTION = "preProcessErrorMessage";

    // JavaScript create timer name function name
    private static final String TIMER_NAME_FUNCTION = "createTimerName";

    // JavaScript calculate wait interval function name
    private static final String WAIT_INTERVAL_SEC_FUNCTION = "calculateWaitIntervalSecs";

    private final JavaScriptHandlerEntity<TLDeciderReturnV2> entity;

    /**
     * The constructor method for DnpDeciderErrorMessageMessageProcessorJsV2
     *
     * @param builder - Builder
     */
    public DnpDeciderErrorMessageMessageProcessorJsV2(DnpMessageProcessorV2Builder builder) {
        super(builder);

        this.entity = new JavaScriptHandlerEntity<>(moduleContext, jsMessageHandlerInfo,
                DEFAULT_EXPORTS, TLDeciderReturnV2.class);
        initMessageServiceAndType();
    }

    @Override
    public ApplicationEntity<?> getApplicationEntity() {
        return entity;
    }

    @Override
    public DnpContextBuilder.BuilderType getBuilderType() {
        return BUILDER_TYPE;
    }

    @Override
    protected Single<MPFIntermediateMessageV2> decodeAndValidatePayload(
            MPFIntermediateMessageV2 mpfIntermediateMessage, String payload) {
        return makePayloadForJsHandler(mpfIntermediateMessage, payload);
    }

    @Override
    protected <T extends TLObject> Single<TLDeciderReturnV2> handleMessage(
            MPFIntermediateMessageV2 mpfIntermediateMessage, T payload) {
        return verifyPolicy(moduleConfig, getName(),
                mpfIntermediateMessage.getContextLogger(), mpfIntermediateMessage,
                mpfIntermediateMessage.getDecodedPayload())
                .flatMap(verifyResult -> {
                    DnpContextJs jsContext = (DnpContextJs) mpfIntermediateMessage.getContext();
                    MPFMessageJs payloadWrapper = new SingleMessageImplJs(mpfIntermediateMessage, payload);
                    Timer.Sample sample = Timer.start();
                    return preProcessErrorMessage(jsContext, payloadWrapper)
                            .andThen(Single.defer(() ->
                                    handleErrorMessage(jsContext, mpfIntermediateMessage, payload)))
                            .doOnEvent((ign, ex) -> sample.stop(createMessageHandlerTimer(mpfIntermediateMessage,
                                    MESSAGE_HANDLER_TYPE_ERROR_TIMER_TAG_VALUE,
                                    MESSAGE_HANDLER_CODE_TYPE_JS_TAG)))
                            .flatMap(response -> response == null
                                    ? Single.error(new MPFBadRequestException("TL Decider Error return is empty"))
                                    : Single.just(response));
                });
    }

    @Override
    protected String getHandlerClassName() {
        return moduleContext.getModuleName() + "." + entity.getLoggerName();
    }

    /**
     * Create a new default error handler with timer name and wait interval from custom error handler overrides
     *
     * @param context       DNP Context JS
     * @param jsMessage     js message payload to get the override values
     * @param errMessage    Error message to retrieve the retry count
     * @param singleMessage Single message to retrieve the park back off in seconds
     * @return new default error handler with timer name and wait interval\
     */
    private <T extends TLObject> Single<TLDefaultMpfErrorHandler> getDefaultErrorHandler(
            DnpContextJs context,
            MPFMessageJs jsMessage,
            SingleMessage<EnvironmentManagerMpfErrorPayloadV2> errMessage,
            SingleMessage<T> singleMessage) {
        return Single.zip(createTimerName(context, jsMessage),
                calculateWaitIntervalSecs(context, jsMessage,
                        errMessage.getPayload().getData().getCurrentRetryCount(),
                        singleMessage.getPayloadWrapper().getRetryConfiguration().getParkBackOffInSeconds()),
                (timerName, waitInterval) -> new TLDefaultMpfErrorHandler(timerName.orElse(null),
                        waitInterval.orElse(null)));
    }

    /**
     * Determine if the default behaviour needs to be invoked from the custom js error handler override.
     * If default behaviour doesn't need to be invoked, invoke process message from custom js error handler.
     *
     * @param context                   DNP Context JS
     * @param mpfIntermediateMessage    intermediate message wrapped around payload
     * @param payload                   message payload
     * @return Decider return from custom js error handler.
     */
    private <T extends TLObject> Single<TLDeciderReturnV2> handleErrorMessage(DnpContextJs context,
                                                                      MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                                      T payload) {
        SingleMessage<T> singleMessage = buildSingleMessage(mpfIntermediateMessage, payload);
        MPFMessageJs jsMessage = new SingleMessageImplJs(mpfIntermediateMessage, payload);
        return MessageUtils.getSingleErrorMessage(singleMessage, mpfIntermediateMessage)
                .flatMap(errMessage -> getDefaultErrorHandler(context, jsMessage, errMessage, singleMessage)
                        .flatMap(defaultMpfErrorHandler -> useDefaultRetry(context, jsMessage,
                                errMessage, defaultMpfErrorHandler)
                                .flatMap(useDefault -> {
                                    if (useDefault) {
                                        return defaultMpfErrorHandler.processMessage(context.contextRx(), errMessage)
                                                .onErrorResumeNext(err -> {
                                                    context.log().error("Default error handler returned an error. "
                                                            + "Passing control to custom error handler", err);
                                                    return processMessage(context, jsMessage);
                                                });
                                    } else {
                                        return processMessage(context, jsMessage);
                                    }
                                })
                        ))
                .doOnError(err -> {
                    if (!singleMessage.getPayloadWrapper().hasCaller()) {
                        context.log().error("Error was returned from error handler"
                                + " but the message has no caller and will be sent to the "
                                + "DLQ. The error needs to be handled at this message "
                                + "service", err);
                    }
                });

    }

    /**
     * Execute JS method from custom js error handler.
     *
     * @param context           DNP Context JS
     * @param payloadWrapper    JS message to handle
     * @return Decider return from custom js error handler execution
     */
    private Single<TLDeciderReturnV2> processMessage(DnpContextJs context, MPFMessageJs payloadWrapper) {
        long timeout = getExecuteTimeout();
        return coordinator.executeEntity(entity, context, timeout, HANDLER_FUNC, context, payloadWrapper);
    }

    /**
     * Determine whether to use the default retry behaviour from calling the custom error handler override
     *
     * @param context                   DNP context JS
     * @param payloadWrapper            JS message to handle
     * @param singleMessage             SingleMessage to use in the default error handler
     * @param defaultMpfErrorHandler    Default error handler to use the default behaviour in case of an error
     * @return single of boolean whether to use the default retry behaviour
     */
    public Single<Boolean> useDefaultRetry(DnpContextJs context, MPFMessageJs payloadWrapper,
                                            SingleMessage<EnvironmentManagerMpfErrorPayloadV2> singleMessage,
                                            TLDefaultMpfErrorHandler defaultMpfErrorHandler) {
        return coordinator.executeEntityUndecoded(entity, context, 0, USE_DEFAULT_FUNCTION,
                        context, payloadWrapper)
                .map(Boolean::valueOf)
                .onErrorReturn(ex -> {
                    if ((ex instanceof UnsupportedOperationException)) {
                        context.log().debug("useDefaultRetry override is not provided. Using default method "
                                + "or has a wrong return type. Exception: ", ex);
                    } else {
                        context.log().error("Error invoking useDefaultRetry override: ", ex);
                    }
                    return defaultMpfErrorHandler.useDefaultRetry(context.contextRx(), singleMessage);
                });

    }

    /**
     * Execute js custom error handler method to calculate wait interval in seconds override
     *
     * @param context               DNP context JS
     * @param payloadWrapper        js error message
     * @param currentRetryCount     Current retry count to calculate wait interval
     * @param parkBackOffInSeconds  park back off in seconds to calculate wait interval
     * @return Single of optional of wait interval in seconds
     */
    public Single<Optional<Long>> calculateWaitIntervalSecs(DnpContextJs context, MPFMessageJs payloadWrapper,
                                                   int currentRetryCount, long parkBackOffInSeconds) {
        boolean linearBackoffConfig = MapUtils.getBoolean(moduleContext.getConfigMap(), USE_LINEAR_BACKOFF,
                DEFAULT_USE_LINEAR_BACKOFF);
        long maxBackoffInSeconds = MapUtils.getLong(moduleContext.getConfigMap(), MAX_BACKOFF_IN_SECONDS,
                DEFAULT_MAX_BACKOFF_IN_SECONDS);
        if (linearBackoffConfig) {
            long waitInterval = currentRetryCount * 2 * parkBackOffInSeconds;
            if (waitInterval > maxBackoffInSeconds) {
                waitInterval = maxBackoffInSeconds;
            }
            return Single.just(Optional.of(waitInterval));
        }
        return coordinator.executeEntityUndecoded(entity, context, 0, WAIT_INTERVAL_SEC_FUNCTION,
                        payloadWrapper, currentRetryCount, parkBackOffInSeconds)
                .doOnSuccess(response -> context.log().debug("Value returned from " + WAIT_INTERVAL_SEC_FUNCTION
                        + " override: {}", response))
                .map(stringResponse -> {
                    if (Long.parseLong(stringResponse) > maxBackoffInSeconds) {
                        return Optional.of(maxBackoffInSeconds);
                    } else {
                        return Optional.of(Long.valueOf(stringResponse));
                    }
                })
                .onErrorReturn(ex -> {
                    if ((ex instanceof UnsupportedOperationException)) {
                        context.log().debug(WAIT_INTERVAL_SEC_FUNCTION + " override is not provided "
                                + "or has a wrong return type. Using default method. Exception: ", ex);
                    } else {
                        context.log().error("Error invoking " + WAIT_INTERVAL_SEC_FUNCTION + " override: ", ex);
                    }
                    return Optional.empty();
                });
    }

    /**
     * Execute the custom js error handler method to create timer name
     *
     * @param context           DNP context JS
     * @param payloadWrapper    js error message
     * @return single of optional of timer name
     */
    public Single<Optional<String>> createTimerName(DnpContextJs context, MPFMessageJs payloadWrapper) {
        return coordinator.executeEntityUndecoded(entity, context, 0, TIMER_NAME_FUNCTION, payloadWrapper)
                .doOnSuccess(response -> context.log().debug("Value returned from createTimer "
                        + "override: {}", response))
                .map(Optional::of)
                .onErrorReturn(ex -> {
                    if ((ex instanceof UnsupportedOperationException)) {
                        context.log().debug("createTimerName override is not provided or has a wrong return type. "
                                + "Using default method. Exception: ", ex);
                    } else {
                        context.log().error("Error invoking createTimerName override: ", ex);
                    }
                    return Optional.empty();
                });
    }

    /**
     * Error message preProcessing method override from custom js error handler.
     *
     * @param context           DNP context JS
     * @param payloadWrapper    js error message
     * @return Completable
     */
    public Completable preProcessErrorMessage(DnpContextJs context, MPFMessageJs payloadWrapper) {
        return coordinator.executeEntityUndecoded(entity, context, 0, PRE_PROCESS_FUNCTION,
                        context, payloadWrapper)
                .ignoreElement()
                .onErrorComplete(ex -> {
                    if (!(ex instanceof UnsupportedOperationException)) {
                        context.log().error("An error occurred during JS preProcessErrorMessage invocation: ", ex);
                    }
                    return true;
                });
    }

}
