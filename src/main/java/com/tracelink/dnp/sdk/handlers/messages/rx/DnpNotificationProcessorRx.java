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
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * The class for reactive notification processor
 */
public class DnpNotificationProcessorRx extends DnpBaseNotificationProcessor implements DnpMessageProcessorRx {

    private final Map<MPFMessageClass, Timer> messageHandlerRxTimers = new HashMap<>();

    /**
     * The constructor method for DnpNotificationProcessorRx
     *
     * @param builder   - DnpMessageProcessorBuilder
     */
    public DnpNotificationProcessorRx(DnpMessageProcessorBuilder builder) {

        super(builder);
        initMessageServiceAndType();
        buildNotificationProcessorRxMetrics();
    }

    private void buildNotificationProcessorRxMetrics() {
        DefaultMetricRegistry registry = DefaultMetricRegistry.instance(moduleContext);
        for (MPFMessageClass messageClass : MPFMessageClass.values()) {
            messageHandlerRxTimers.put(messageClass, registry.timer(MESSAGE_HANDLER_TIMER_METRIC_CLASS,
                    MESSAGE_HANDLER_TIMER_METRIC_NAME,
                    Pair.of(MESSAGE_CLASS_TIMER_TAG_KEY, messageClass.name()),
                    Pair.of(MESSAGE_HANDLER_TYPE_TIMER_TAG_KEY,
                            MESSAGE_HANDLER_TYPE_NOTIFICATION_TIMER_TAG_VALUE),
                    Pair.of(MESSAGE_HANDLER_CODE_TYPE_TIMER_TAG_KEY,
                            MESSAGE_HANDLER_CODE_TYPE_RX_TIMER_TAG_VALUE)));
        }
    }

    /**
     * Get annotation for reactive notification handler
     *
     * @return Try of TLMessageHandler
     */
    @Override
    protected Try<TLMessageHandler> getAnnotationInformation() {
        return AnnotationProcessor.getAnnotation(notificationMessageHandlerRx.getClass(), TLMessageHandler.class);
    }

    @Override
    protected Single<TLNotificationMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();
        return verifyPolicy(moduleConfig, getName(), defaultLogger,
                mpfIntermidateMessage, mpfIntermidateMessage.getPayload())
                .flatMap(x -> mpfIntermidateMessage.getContext()
                        .switchIfEmpty(Single.error(new IllegalStateException("Fail to get DnpContextRx")))
                        .map(DnpContextRx.class::cast)
                        .flatMap(dnpContextRx -> Try.of(() -> {
                            Optional<Timer> timer = Optional.ofNullable(messageHandlerRxTimers.get(mpfIntermidateMessage
                                    .getMessageInternal().getMpfHeaderInternal().getMessageClass()));
                            return timer.isPresent()
                                    ? timer.get().record(() -> notificationMessageHandlerRx
                                    .processMessage(dnpContextRx, mpfContext, mpfIntermidateMessage.getPayload()))
                                    : notificationMessageHandlerRx
                                    .processMessage(dnpContextRx, mpfContext, mpfIntermidateMessage.getPayload());
                        }).getOrElseGet(err -> Single.error(new MessageProcessException(err.getMessage(), err)))
                                        .flatMap(NotificationMessageUtils.handleNotificationMessageReturn())
                        ));
    }

}
