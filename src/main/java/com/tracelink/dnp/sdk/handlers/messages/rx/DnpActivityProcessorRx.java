/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.rx;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.api.handlers.messages.rx.TLActivityMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLActivityMessageReturn;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnError;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseActivityProcessor;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.ActivityMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.functions.Function;
import io.vertx.reactivex.core.Vertx;
import org.jetbrains.annotations.NotNull;

import java.util.concurrent.ExecutorService;

/**
 * The class for reactive activity processor
 */
public class DnpActivityProcessorRx extends DnpBaseActivityProcessor {

    private TLActivityMessageHandlerRx activityMessageHandler;
    private String messageService;
    private String messageType;

    /**
     * The constructor method for DnpActivityProcessorRx
     * @param vertx                         - vertx
     * @param threadPool                    - thread pool to execute non-reactive message handlers
     * @param moduleConfig                  - module configs
     * @param moduleContext                 - module context
     * @param activityMessageHandler        - activity message handler
     * @param licensePlate                  - license plate
     */
    public DnpActivityProcessorRx(Vertx vertx,
                                  ExecutorService threadPool,
                                  JsonObject moduleConfig,
                                  ModuleContext moduleContext,
                                  TLActivityMessageHandlerRx activityMessageHandler,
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
     * Get annotations for reactive active handler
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
        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();
        return mpfIntermidateMessage.getContext()
                .switchIfEmpty(Single.error(new MPFInternalServerErrorException("Fail to get DnpContextRx")))
                .map(DnpContextRx.class::cast)
                .flatMap(dnpContextRx -> Try.of(() -> activityMessageHandler.processMessage(dnpContextRx, mpfContext,
                        mpfIntermidateMessage.getPayload()))
                        .getOrElseGet(err -> Single.error(new MessageProcessException(err.getMessage(), err)))
                        .flatMap(ActivityMessageUtils.handleActivityMessageReturn())
                );
    }
}
