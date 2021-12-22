/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.v1.nonrx;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnError;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpBaseNotificationProcessorV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.utils.functional.Try;

import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;

/**
 * The class for non-reactive notification processor
 */
public class DnpNotificationProcessorNonRxV1 extends DnpBaseNotificationProcessorV1 implements
        DnpMessageProcessorNonRxV1 {

    /**
     * Constructor for DnpNotificationProcessor
     *
     * @param builder - DnpMessageProcessorBuilder
     */
    public DnpNotificationProcessorNonRxV1(DnpMessageProcessorV1Builder builder) {

        super(builder);
        this.initMessageServiceAndType();
    }

    @Override
    public DnpContextBuilder.BuilderType getBuilderType() {
        return BUILDER_TYPE;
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
    protected Single<TLNotificationMessageReturnSuccess> handleMessage(
            MPFIntermediateMessageV1 mpfIntermediateMessage) {
        return Single.defer(() -> handleMessageNonRx(mpfIntermediateMessage))
                .subscribeOn(Schedulers.io());
    }

    private Single<TLNotificationMessageReturnSuccess> handleMessageNonRx(
            MPFIntermediateMessageV1 mpfIntermediateMessage) {

        MPFContext mpfContext = mpfIntermediateMessage.getMpfContext();

        return verifyPolicy(moduleConfig, getName(), defaultLogger,
                mpfIntermediateMessage, mpfIntermediateMessage.getPayload())
                .flatMap(x -> Try.ofNullable(mpfIntermediateMessage.getContext())
                        .mapException(Throwable::getCause)
                        .map(DnpContext.class::cast)
                        .map(dnpContext -> createMessageHandlerTimer(mpfIntermediateMessage,
                                MESSAGE_HANDLER_TYPE_NOTIFICATION_TIMER_TAG_VALUE,
                                MESSAGE_HANDLER_CODE_TYPE_NON_RX_TIMER_TAG_VALUE)
                                .record(() -> notificationMessageHandler
                                        .processMessage(dnpContext, mpfContext, mpfIntermediateMessage.getPayload())))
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
