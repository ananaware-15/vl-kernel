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
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

import static java.util.Objects.nonNull;

/**
 * The class for reactive notification processor
 */
public class DnpNotificationProcessorRx extends DnpBaseNotificationProcessor implements DnpMessageProcessorRx {


    /**
     * The constructor method for DnpNotificationProcessorRx
     *
     * @param builder   - DnpMessageProcessorBuilder
     */
    public DnpNotificationProcessorRx(DnpMessageProcessorBuilder builder) {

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
    protected String getLoggerName() {
        return nonNull(notificationMessageHandlerRx)
                ? notificationMessageHandlerRx.getClass().getName()
                : this.getClass().getName();
    }

    @Override
    protected Single<TLNotificationMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();
        return verifyPolicy(moduleConfig, getName(), defaultLogger,
            mpfIntermidateMessage, mpfIntermidateMessage.getPayload())
            .filter(val -> val)
            .switchIfEmpty(Single.error(new ForbiddenException("Unauthorized to execute the action")))
            .flatMap(x -> mpfIntermidateMessage.getContext()
                .switchIfEmpty(Single.error(new IllegalStateException("Fail to get DnpContextRx")))
                .map(DnpContextRx.class::cast)
                .flatMap(dnpContextRx -> Try.of(() -> notificationMessageHandlerRx.processMessage(dnpContextRx,
                        mpfContext, mpfIntermidateMessage.getPayload()))
                        .getOrElseGet(err -> Single.error(new MessageProcessException(err.getMessage(), err)))
                        .flatMap(NotificationMessageUtils.handleNotificationMessageReturn())
                ));
    }

}
