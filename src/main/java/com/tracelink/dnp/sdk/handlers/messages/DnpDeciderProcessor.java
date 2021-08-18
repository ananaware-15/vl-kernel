/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnError;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.tuple.Pair;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * The class for non-reactive decider processor
 */
public class DnpDeciderProcessor extends DnpBaseDeciderProcessor implements DnpMessageProcessor {

    private final Map<MPFMessageClass, Timer> messageHandlerTimers = new HashMap<>();

    /**
     * Constructor for DnpDeciderProcessor
     *
     * @param builder   - DnpMessageProcessorBuilder
     */
    public DnpDeciderProcessor(DnpMessageProcessorBuilder builder) {

        super(builder);
        initMessageServiceAndType();
        buildDeciderProcessorMetrics();
    }

    private void buildDeciderProcessorMetrics() {
        DefaultMetricRegistry registry = DefaultMetricRegistry.instance(moduleContext);
        for (MPFMessageClass messageClass : MPFMessageClass.values()) {
            messageHandlerTimers.put(messageClass, registry.timer(MESSAGE_HANDLER_TIMER_METRIC_CLASS,
                    MESSAGE_HANDLER_TIMER_METRIC_NAME,
                    Pair.of(MESSAGE_CLASS_TIMER_TAG_KEY, messageClass.name()),
                    Pair.of(MESSAGE_HANDLER_TYPE_TIMER_TAG_KEY,
                            MESSAGE_HANDLER_TYPE_DECIDER_TIMER_TAG_VALUE),
                    Pair.of(MESSAGE_HANDLER_CODE_TYPE_TIMER_TAG_KEY,
                            MESSAGE_HANDLER_CODE_TYPE_NON_RX_TIMER_TAG_VALUE)));
        }
    }

    /**
     * Get annotation for non-reactive decider handler
     *
     * @return Try of TLMessageHandler
     */
    @Override
    protected Try<TLMessageHandler> getAnnotationInformation() {
        return AnnotationProcessor.getAnnotation(deciderMessageHandler.getClass(), TLMessageHandler.class);
    }

    @Override
    protected Single<TLDeciderMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.defer(() -> handleMessageNonRx(mpfIntermidateMessage))
                .subscribeOn(Schedulers.io());
    }

    private Single<TLDeciderMessageReturnSuccess> handleMessageNonRx(MPFIntermidateMessage mpfIntermidateMessage) {

        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();

        return verifyPolicy(moduleConfig, getName(), defaultLogger,
                mpfIntermidateMessage, mpfIntermidateMessage.getPayload())
                .flatMap(x -> Try.of(() -> mpfIntermidateMessage.getContext().blockingGet())
                        .mapException(Throwable::getCause)
                        .map(DnpContext.class::cast)
                        .map(dnpContext -> {
                            Optional<Timer> timer = Optional.ofNullable(messageHandlerTimers.get(mpfIntermidateMessage
                                    .getMessageInternal().getMpfHeaderInternal().getMessageClass()));
                            return timer.isPresent()
                                    ? timer.get().record(() -> deciderMessageHandler
                                    .processMessage(dnpContext, mpfContext, mpfIntermidateMessage.getPayload()))
                                    : deciderMessageHandler
                                    .processMessage(dnpContext, mpfContext, mpfIntermidateMessage.getPayload());
                        })
                        .mapException(err -> new MessageProcessException(err.getMessage(), err))
                        .flatMap(deciderMessageReturn -> {
                            if (!deciderMessageReturn.isError()) {
                                return Try.success(deciderMessageReturn)
                                        .map(TLDeciderMessageReturnSuccess.class::cast);
                            } else {
                                TLMessageErrorResponse errorResponse
                                        = ((TLDeciderMessageReturnError) deciderMessageReturn).getErrorResponse();
                                return Try.failure(MPFErrorHandlingUtil
                                        .createDnpExceptionFromTLMessageErrorResponse((errorResponse)));
                            }
                        }).toSingle());
    }
}
