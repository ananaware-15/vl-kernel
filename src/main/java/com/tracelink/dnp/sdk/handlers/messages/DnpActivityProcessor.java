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
import com.tracelink.dnp.api.messages.TLActivityMessageReturnError;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;

/**
 * The class for non-reactive activity processor
 */
public class DnpActivityProcessor extends DnpBaseActivityProcessor implements DnpMessageProcessor {

    /**
     * The constructor method for DnpActivityProcessor
     *
     * @param builder   - DnpMessageProcessorBuilder
     */
    public DnpActivityProcessor(DnpMessageProcessorBuilder builder) {

        super(builder);
        initMessageServiceAndType();
    }

    @Override
    public DnpContextBuilder.BuilderType getBuilderType() {
        return BUILDER_TYPE;
    }

    /**
     * Get annotations for non-reactive active handler
     *
     * @return Try of TLMessageHandler
     */
    @Override
    protected Try<TLMessageHandler> getAnnotationInformation() {
        return AnnotationProcessor.getAnnotation(activityMessageHandler.getClass(), TLMessageHandler.class);
    }

    @Override
    protected Single<TLActivityMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.defer(() -> handleMessageNonRx(mpfIntermidateMessage))
                .subscribeOn(Schedulers.io());
    }

    private Single<TLActivityMessageReturnSuccess> handleMessageNonRx(MPFIntermidateMessage mpfIntermidateMessage) {

        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();


        return verifyPolicy(moduleConfig, getName(), defaultLogger,
                mpfIntermidateMessage, mpfIntermidateMessage.getPayload())
                .flatMap(x -> Try.ofNullable(mpfIntermidateMessage.getContext())
                        .mapException(Throwable::getCause)
                        .map(DnpContext.class::cast)
                        .map(dnpContext -> createMessageHandlerTimer(mpfIntermidateMessage,
                                MESSAGE_HANDLER_TYPE_ACTIVITY_TIMER_TAG_VALUE,
                                MESSAGE_HANDLER_CODE_TYPE_NON_RX_TIMER_TAG_VALUE)
                                .record(() -> activityMessageHandler
                                        .processMessage(dnpContext, mpfContext, mpfIntermidateMessage.getPayload())))
                        .mapException(err -> new MessageProcessException(err.getMessage(), err))
                        .flatMap(activityMessageReturn -> {
                            if (!activityMessageReturn.isError()) {
                                return Try.success(activityMessageReturn)
                                        .map(TLActivityMessageReturnSuccess.class::cast);
                            } else {
                                TLMessageErrorResponse errorResponse =
                                        ((TLActivityMessageReturnError) activityMessageReturn).getErrorResponse();
                                return Try.failure(MPFErrorHandlingUtil
                                        .createDnpExceptionFromTLMessageErrorResponse((errorResponse)));
                            }
                        })
                        .toSingle());
    }
}
