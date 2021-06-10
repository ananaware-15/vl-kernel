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
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnError;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;

import static java.util.Objects.nonNull;

/**
 * The class for non-reactive decider processor
 */
public class DnpDeciderProcessor extends DnpBaseDeciderProcessor implements DnpMessageProcessor {

    /**
     * Constructor for DnpDeciderProcessor
     *
     * @param builder   - DnpMessageProcessorBuilder
     */
    public DnpDeciderProcessor(DnpMessageProcessorBuilder builder) {

        super(builder);
        initMessageServiceAndType();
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
    protected String getLoggerName() {
        return nonNull(deciderMessageHandler) ? deciderMessageHandler.getClass().getName() : this.getClass().getName();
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
            .filter(val -> val)
            .switchIfEmpty(Single.error(new ForbiddenException("Unauthorized to execute the action")))
                .flatMap(x -> Try.of(() -> mpfIntermidateMessage.getContext().blockingGet())
                .mapException(Throwable::getCause)
                .map(DnpContext.class::cast)
                .map(dnpContext -> deciderMessageHandler
                        .processMessage(dnpContext, mpfContext, mpfIntermidateMessage.getPayload()))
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
