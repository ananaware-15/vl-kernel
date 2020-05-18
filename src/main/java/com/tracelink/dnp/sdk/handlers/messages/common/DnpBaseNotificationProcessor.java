/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.common;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.repo.TLNotificationHandlersRepo;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.ExecutorService;

public abstract class DnpBaseNotificationProcessor implements TLMessageProcessor {

    protected TLNotificationHandlersRepo notificationHandlersRepo;
    protected ContextLogger defaultLogger;

    protected final Vertx vertx;
    protected final ExecutorService threadPool;
    protected final JsonObject moduleConfig;
    protected final ModuleContext moduleContext;

    protected DnpBaseNotificationProcessor(Vertx vertx,
                                           ExecutorService threadPool,
                                           JsonObject moduleConfig,
                                           ModuleContext moduleContext,
                                           String licensePlate) {

        this.notificationHandlersRepo = TLNotificationHandlersRepo.getInstance();
        this.vertx = vertx;
        this.threadPool = threadPool;
        this.moduleConfig = moduleConfig;
        this.moduleContext = moduleContext;
        this.defaultLogger = createLogger(licensePlate);
    }

    /**
     * Register notification processor
     * @param context   - TLContext
     * @return Completable
     */
    @Override
    public Completable register(TLContext context) {
        return Completable.fromRunnable(() -> notificationHandlersRepo.addNotificationHandler(this));
    }

    /**
     * Un-Register notification processor
     * @param context   - TLContext
     * @return Completable
     */
    @Override
    public Completable unregister(TLContext context) {
        return Completable.fromRunnable(() -> notificationHandlersRepo.removeNotificationHandler(this));
    }

    /**
     * Get prefix for notification handler
     * @return  prefix
     */
    @Override
    public String getPrefix() {

        return moduleContext.getPrefix();
    }

    /**
     * Abstract method to get annotations for reactive or nonreactive notification handlers
     * @return Try of TLMessageHandler
     */
    protected abstract Try<TLMessageHandler> getAnnotationInformation();

    protected abstract Single<TLNotificationMessageReturn> handleNotification(MPFIntermidateMessage intermidateMessage);

    @Override
    public Single<MPFIntermidateMessage> processMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.just(mpfIntermidateMessage)
                .map(this::preProcess)
                .flatMap(this::handleNotification)
                .map(notificationMessageReturn -> postProcess(mpfIntermidateMessage, notificationMessageReturn));

    }

    // TODO pre process
    private MPFIntermidateMessage preProcess(MPFIntermidateMessage mpfIntermidateMessage) {
        return mpfIntermidateMessage;
    }

    // TODO post process
    private MPFIntermidateMessage postProcess(MPFIntermidateMessage mpfIntermidateMessage, TLNotificationMessageReturn notificationMessageReturn) {
        return mpfIntermidateMessage;
    }

    private ContextLogger createLogger(String licensePlate) {
        return Utils.createLogger(vertx, "default", "startup", "prometheus",
                this.getClass(), licensePlate);
    }
}
