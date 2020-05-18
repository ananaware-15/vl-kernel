/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.common;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.repo.TLActivityHandlersRepo;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.ExecutorService;

public abstract class DnpBaseActivityProcessor implements TLMessageProcessor {

    private TLActivityHandlersRepo activityHandlersRepo;
    protected ContextLogger defaultLogger;

    protected final Vertx vertx;
    protected final ExecutorService threadPool;
    protected final JsonObject moduleConfig;
    protected final ModuleContext moduleContext;

    protected DnpBaseActivityProcessor(Vertx vertx,
                                       ExecutorService threadPool,
                                       JsonObject moduleConfig,
                                       ModuleContext moduleContext,
                                       String licensePlate) {

        this.activityHandlersRepo = TLActivityHandlersRepo.getInstance();
        this.vertx = vertx;
        this.threadPool = threadPool;
        this.moduleConfig = moduleConfig;
        this.moduleContext = moduleContext;
        this.defaultLogger = createLogger(licensePlate);
    }

    /**
     * Register activity processor
     * @param context   - TLContext
     * @return Completable
     */
    @Override
    public Completable register(TLContext context) {
        return Completable.fromRunnable(() -> activityHandlersRepo.addActivityHandler(this));
    }

    /**
     * Un-Register activity processor
     * @param context   - TLContext
     * @return Completable
     */
    @Override
    public Completable unregister(TLContext context) {
        return Completable.fromRunnable(() -> activityHandlersRepo.removeActivityHandler(this));
    }

    /**
     * Get prefix for activity handler
     * @return  prefix
     */
    @Override
    public String getPrefix() {

        return moduleContext.getPrefix();
    }

    @Override
    public Single<MPFIntermidateMessage> processMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        // TODO add logic for activity handler process
        return null;
    }

    /**
     * Abstract method to get annotations for reactive or nonreactive activity handlers
     * @return Try of TLMessageHandler
     */
    protected abstract Try<TLMessageHandler> getAnnotationInformation();

    private ContextLogger createLogger(String licensePlate) {
        return Utils.createLogger(vertx, "default", "startup", "prometheus",
                this.getClass(), licensePlate);
    }

}
