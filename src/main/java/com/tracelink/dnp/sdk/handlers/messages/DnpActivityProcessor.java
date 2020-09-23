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
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.api.messages.TLActivityMessageReturn;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnError;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseActivityProcessor;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.ExecutorService;

/**
 * The class for non-reactive activity processor
 */
public class DnpActivityProcessor extends DnpBaseActivityProcessor {

    private TLActivityMessageHandler activityMessageHandler;
    private String messageService;
    private String messageType;

    /**
     * The constructor method for DnpActivityProcessor
     * @param vertx                         - vertx
     * @param threadPool                    - thread pool to execute non-reactive message handlers
     * @param moduleConfig                  - module configs
     * @param moduleContext                 - module context
     * @param activityMessageHandler        - activity handler
     * @param licensePlate                  - license plate
     */
    public DnpActivityProcessor(Vertx vertx,
                                ExecutorService threadPool,
                                JsonObject moduleConfig,
                                ModuleContext moduleContext,
                                TLActivityMessageHandler activityMessageHandler,
                                String licensePlate) {

        super(vertx, threadPool, moduleConfig, moduleContext, licensePlate);
        this.activityMessageHandler = activityMessageHandler;

        getAnnotationInformation()
                .onSuccess(annotations -> {
                    this.messageService = annotations.messageService();
                    this.messageType = annotations.messageType();
                })
                .orElseThrow(err -> {
                    String errMsg = String.format("Fail to get message handler annotation for %s",
                            this.getClass().getSimpleName());
                    throw new IllegalArgumentException(errMsg, err);
                });
    }

    @Override
    public Completable register(TLContext context) {
        return super.register(context)
                .andThen(Completable.fromRunnable(() ->
                        activityHandlersRepo.addActivityMessageService(messageService, messageType))
                );
    }

    /**
     * Get annotations for non-reactive active handler
     * @return  Try of TLMessageHandler
     */
    @Override
    protected Try<TLMessageHandler> getAnnotationInformation() {
        return AnnotationProcessor.getAnnotation(activityMessageHandler.getClass(), TLMessageHandler.class);
    }

    @Override
    public String getName() {
        return String.format("%s:%s", messageService, messageType);
    }

    @Override
    protected Single<TLActivityMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return RxUtils.rxBlocking(() -> handleMessageNonRx(mpfIntermidateMessage), threadPool)
                .flatMap(Try::toSingle);
    }

    private Try<TLActivityMessageReturnSuccess> handleMessageNonRx(MPFIntermidateMessage mpfIntermidateMessage) {

        DnpContext dnpContext = (DnpContext)(mpfIntermidateMessage.getContext().blockingGet());
        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();

        return Try.of(() ->
                activityMessageHandler
                        .processMessage(dnpContext , mpfContext, mpfIntermidateMessage.getPayload())
        ).mapException(err -> new MessageProcessException(err.getMessage(), err))
                .flatMap(activityMessageReturn -> {
                    if (!activityMessageReturn.isError()) {
                        return Try.success(activityMessageReturn)
                                .map(TLActivityMessageReturnSuccess.class::cast);
                    } else {
                        TLMessageErrorResponse errorResponse
                                = ((TLActivityMessageReturnError)activityMessageReturn).getErrorResponse();
                        return Try.failure(MPFErrorHandlingUtil
                                .createDnpExceptionFromTLMessageErrorResponse((errorResponse)));
                    }
                });
    }
}
