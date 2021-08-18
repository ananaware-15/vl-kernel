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
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnError;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseNotificationProcessor;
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
 * The class for non-reactive notification processor
 */
public class DnpNotificationProcessor extends DnpBaseNotificationProcessor implements DnpMessageProcessor {

    private final Map<MPFMessageClass, Timer> messageHandlerTimers = new HashMap<>();

    /**
     * Constructor for DnpNotificationProcessor
     *
     * @param builder - DnpMessageProcessorBuilder
     */
    public DnpNotificationProcessor(DnpMessageProcessorBuilder builder) {

        super(builder);
        this.initMessageServiceAndType();
        buildNotificationProcessorMetrics();
    }

    private void buildNotificationProcessorMetrics() {
        DefaultMetricRegistry registry = DefaultMetricRegistry.instance(moduleContext);
        for (MPFMessageClass messageClass : MPFMessageClass.values()) {
            messageHandlerTimers.put(messageClass, registry.timer(MESSAGE_HANDLER_TIMER_METRIC_CLASS,
                    MESSAGE_HANDLER_TIMER_METRIC_NAME,
                    Pair.of(MESSAGE_CLASS_TIMER_TAG_KEY, messageClass.name()),
                    Pair.of(MESSAGE_HANDLER_TYPE_TIMER_TAG_KEY,
                            MESSAGE_HANDLER_TYPE_NOTIFICATION_TIMER_TAG_VALUE),
                    Pair.of(MESSAGE_HANDLER_CODE_TYPE_TIMER_TAG_KEY,
                            MESSAGE_HANDLER_CODE_TYPE_NON_RX_TIMER_TAG_VALUE)));
        }
    }

    /**
     * Get annotation for non-reactive notification handler
     *
     * @return Try of TLMessageHandler
     */
    @Override
    protected Try<TLMessageHandler> getAnnotationInformation() {
        return AnnotationProcessor.getAnnotation(notificationMessageHandler.getClass(), TLMessageHandler.class);
    }

    @Override
    protected Single<TLNotificationMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.defer(() -> handleMessageNonRx(mpfIntermidateMessage))
                .subscribeOn(Schedulers.io());
    }

    private Single<TLNotificationMessageReturnSuccess> handleMessageNonRx(MPFIntermidateMessage mpfIntermidateMessage) {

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
                                    ? timer.get().record(() -> notificationMessageHandler
                                    .processMessage(dnpContext, mpfContext, mpfIntermidateMessage.getPayload()))
                                    : notificationMessageHandler
                                    .processMessage(dnpContext, mpfContext, mpfIntermidateMessage.getPayload());
                        })
                        .mapException(err -> new MessageProcessException(err.getMessage(), err))
                        .flatMap(notificationMessageReturn -> {
                            if (!notificationMessageReturn.isError()) {
                                return Try.success(notificationMessageReturn)
                                        .map(TLNotificationMessageReturnSuccess.class::cast);
                            } else {
                                TLMessageErrorResponse errorResponse
                                        = ((TLNotificationMessageReturnError) notificationMessageReturn)
                                        .getErrorResponse();
                                return Try.failure(MPFErrorHandlingUtil
                                        .createDnpExceptionFromTLMessageErrorResponse((errorResponse)));
                            }
                        }).toSingle());
    }
}
