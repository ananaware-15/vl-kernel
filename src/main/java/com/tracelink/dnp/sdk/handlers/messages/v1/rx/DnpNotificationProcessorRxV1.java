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
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpBaseNotificationProcessorV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;

/**
 * The class for reactive notification processor
 */
public class DnpNotificationProcessorRxV1 extends DnpBaseNotificationProcessorV1 implements DnpMessageProcessorRxV1 {

    /**
     * The constructor method for DnpNotificationProcessorRx
     *
     * @param builder   - DnpMessageProcessorBuilder
     */
    public DnpNotificationProcessorRxV1(DnpMessageProcessorV1Builder builder) {

        super(builder);
        initMessageServiceAndType();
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
                        .flatMap(dnpContextRx -> {
                            Timer.Sample sample = Timer.start();
                            return Try.of(() -> notificationMessageHandlerRx.processMessage(
                                    dnpContextRx, mpfContext, mpfIntermidateMessage.getPayload())
                                            .doOnEvent((ign, ex) -> sample.stop(createMessageHandlerTimer(
                                                    mpfIntermidateMessage,
                                                    MESSAGE_HANDLER_TYPE_NOTIFICATION_TIMER_TAG_VALUE,
                                                    MESSAGE_HANDLER_CODE_TYPE_RX_TIMER_TAG_VALUE))))
                                    .getOrElseGet(err ->
                                            Single.error(new MessageProcessException(err.getMessage(), err)))
                                    .flatMap(NotificationMessageUtils.handleNotificationMessageReturn());
                        }));
    }

}
