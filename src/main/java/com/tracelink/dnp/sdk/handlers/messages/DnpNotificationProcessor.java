/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLNotificationMessageHandler;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseNotificationProcessor;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.ExecutorService;

/**
 * The class for non-reactive notification processor
 *
 * @author: Andy Nie
 */
public class DnpNotificationProcessor extends DnpBaseNotificationProcessor {

    private TLNotificationMessageHandler notificationMessageHandler;
    private String messageService;
    private String messageType;

    /**
     * Constructor for DnpNotificationProcessor
     * @param vertx                         - vertx
     * @param threadPool                    - thread pool to execute non-reactive message handlers
     * @param moduleConfig                  - module configs
     * @param moduleContext                 - module context
     * @param notificationMessageHandler    - notification handler
     * @param licensePlate                  - license plate
     */
    public DnpNotificationProcessor(Vertx vertx,
                                    ExecutorService threadPool,
                                    JsonObject moduleConfig,
                                    ModuleContext moduleContext,
                                    TLNotificationMessageHandler notificationMessageHandler,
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
     * Get annotation for non-reactive notification handler
     * @return Try of TLMessageHandler
     */
    @Override
    protected Try<TLMessageHandler> getAnnotationInformation() {
        return AnnotationProcessor.getAnnotation(notificationMessageHandler.getClass(), TLMessageHandler.class);
    }

    @Override
    public String getName() {
        return String.format("%s:%s", messageService, messageType);
    }
}
