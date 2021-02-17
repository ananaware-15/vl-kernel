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
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnError;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseDeciderProcessor;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.ExecutorService;

/**
 * The class for non-reactive decider processor
 */
public class DnpDeciderProcessor extends DnpBaseDeciderProcessor {

    private final TLDeciderMessageHandler deciderMessageHandler;

    /**
     * Constructor for DnpDeciderProcessor
     *
     * @param vertx                 - vertx
     * @param threadPool            - thread pool to execute non-reactive message handlers
     * @param moduleConfig          - module configs
     * @param moduleContext         - module context
     * @param deciderMessageHandler - decider handler
     * @param licensePlate          - license plate
     */
    public DnpDeciderProcessor(Vertx vertx,
                               ExecutorService threadPool,
                               JsonObject moduleConfig,
                               ModuleContext moduleContext,
                               TLDeciderMessageHandler deciderMessageHandler,
                               String licensePlate) {

        super(vertx, threadPool, moduleConfig, moduleContext, licensePlate);
        this.deciderMessageHandler = deciderMessageHandler;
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
    protected Single<TLDeciderMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return RxUtils.rxBlocking(() -> handleMessageNonRx(mpfIntermidateMessage), threadPool)
                .flatMap(Try::toSingle);
    }

    private Try<TLDeciderMessageReturnSuccess> handleMessageNonRx(MPFIntermidateMessage mpfIntermidateMessage) {

        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();

        return Try.of(() -> mpfIntermidateMessage.getContext().blockingGet())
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
                });
    }
}
