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
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.handlers.messages.rx.TLNotificationMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseNotificationProcessor;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.ExecutorService;

/**
 * The class for reactive notification processor
 */
public class DnpNotificationProcessorRx extends DnpBaseNotificationProcessor {

    private TLNotificationMessageHandlerRx notificationMessageHandler;
    private String messageService;
    private String messageType;

    /**
     * The constructor method for DnpNotificationProcessorRx
     * @param vertx                         - vertx
     * @param threadPool                    - thread pool to execute non-reactive message handlers
     * @param moduleConfig                  - module configs
     * @param moduleContext                 - module context
     * @param notificationMessageHandler    - notification handler
     * @param licensePlate                  - license plate
     */
    public DnpNotificationProcessorRx(Vertx vertx,
                                      ExecutorService threadPool,
                                      JsonObject moduleConfig,
                                      ModuleContext moduleContext,
                                      TLNotificationMessageHandlerRx notificationMessageHandler,
                                      String licensePlate) {

        super(vertx, threadPool, moduleConfig, moduleContext, licensePlate);
        this.notificationMessageHandler = notificationMessageHandler;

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

    /**
     * Get annotation for reactive notification handler
     * @return Try of TLMessageHandler
     */
    @Override
    protected Try<TLMessageHandler> getAnnotationInformation() {
        return AnnotationProcessor.getAnnotation(notificationMessageHandler.getClass(), TLMessageHandler.class);
    }

    @Override
    public Completable register(TLContext context) {
        return super.register(context)
                .andThen(Completable.fromRunnable(() ->
                        notificationHandlersRepo.addNotificationMessageService(messageService, messageType))
                );
    }

    @Override
    protected Single<TLNotificationMessageReturnSuccess> handleMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        MPFContext mpfContext = mpfIntermidateMessage.getMpfContext();
        return mpfIntermidateMessage.getContext()
                .switchIfEmpty(Single.error(new IllegalStateException("Fail to get DnpContextRx")))
                .map(DnpContextRx.class::cast)
                .flatMap(dnpContextRx -> Try.of(() -> notificationMessageHandler.processMessage(dnpContextRx,
                        mpfContext, mpfIntermidateMessage.getPayload()))
                        .getOrElseGet(err -> Single.error(new MessageProcessException(err.getMessage(), err)))
                        .flatMap(NotificationMessageUtils.handleNotificationMessageReturn())
                );
    }

    @Override
    public String getName() {
        return String.format("%s:%s", messageService, messageType);
    }
}
