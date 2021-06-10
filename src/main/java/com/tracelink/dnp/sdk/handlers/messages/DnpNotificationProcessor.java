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
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnError;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;

import static java.util.Objects.nonNull;

/**
 * The class for non-reactive notification processor
 */
public class DnpNotificationProcessor extends DnpBaseNotificationProcessor implements DnpMessageProcessor {

    /**
     * Constructor for DnpNotificationProcessor
     *
     * @param builder   - DnpMessageProcessorBuilder
     */
    public DnpNotificationProcessor(DnpMessageProcessorBuilder builder) {

        super(builder);
        this.initMessageServiceAndType();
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
    protected String getLoggerName() {
        return nonNull(notificationMessageHandler)
                ? notificationMessageHandler.getClass().getName()
                : this.getClass().getName();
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
            .filter(val -> val)
            .switchIfEmpty(Single.error(new ForbiddenException("Unauthorized to execute the action")))
            .flatMap(x -> Try.of(() -> mpfIntermidateMessage.getContext().blockingGet())
                .mapException(Throwable::getCause)
                .map(DnpContext.class::cast)
                .map(dnpContext -> notificationMessageHandler
                    .processMessage(dnpContext, mpfContext, mpfIntermidateMessage.getPayload()))
                .mapException(err -> new MessageProcessException(err.getMessage(), err))
                .flatMap(notificationMessageReturn -> {
                    if (!notificationMessageReturn.isError()) {
                        return Try.success(notificationMessageReturn)
                            .map(TLNotificationMessageReturnSuccess.class::cast);
                    } else {
                        TLMessageErrorResponse errorResponse
                                = ((TLNotificationMessageReturnError) notificationMessageReturn).getErrorResponse();
                        return Try.failure(MPFErrorHandlingUtil
                            .createDnpExceptionFromTLMessageErrorResponse((errorResponse)));
                    }
                }).toSingle());
    }
}
