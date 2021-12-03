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
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnError;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.policy.DnpPolicyClientImpl;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;

/**
 * The class for non-reactive notification processor
 */
public class DnpNotificationProcessor extends DnpBaseNotificationProcessor implements DnpMessageProcessor {

    /**
     * Constructor for DnpNotificationProcessor
     *
     * @param builder - DnpMessageProcessorBuilder
     */
    public DnpNotificationProcessor(DnpMessageProcessorBuilder builder) {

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
    protected Single<TLNotificationMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.defer(() -> handleMessageNonRx(mpfIntermidateMessage))
                .subscribeOn(Schedulers.io());
    }

    private Single<TLNotificationMessageReturnSuccess> handleMessageNonRx(MPFIntermidateMessage mpfIntermidateMessage) {

        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();

        return verifyPolicy(moduleConfig, getName(), defaultLogger,
                mpfIntermidateMessage, mpfIntermidateMessage.getPayload())
                .flatMap(x -> Try.ofNullable(mpfIntermidateMessage.getContext())
                        .mapException(Throwable::getCause)
                        .map(DnpContext.class::cast)
                        .map(dnpContext -> {
                            String opa = ((DnpPolicyClientImpl) dnpContext.policy()).dnpOpaInput.toJson().toString();
                            defaultLogger.info("43588 after verify opa " + opa);
                            return createMessageHandlerTimer(mpfIntermidateMessage,
                                    MESSAGE_HANDLER_TYPE_NOTIFICATION_TIMER_TAG_VALUE,
                                    MESSAGE_HANDLER_CODE_TYPE_NON_RX_TIMER_TAG_VALUE)
                                    .record(() -> notificationMessageHandler
                                            .processMessage(dnpContext, mpfContext,
                                                    mpfIntermidateMessage.getPayload()));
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
