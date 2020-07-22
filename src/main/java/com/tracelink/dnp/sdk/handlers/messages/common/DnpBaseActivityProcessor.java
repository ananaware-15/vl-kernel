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
import com.tracelink.dnp.api.messages.TLActivityMessageReturn;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnError;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.repo.TLActivityHandlersRepo;
import com.tracelink.dnp.sdk.mpf.utils.ActivityMessageUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.concurrent.ExecutorService;

/**
 * The class for BaseActivityProcessor that has common methods for both rx and non-rx ActivityProcessor
 */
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
        this.defaultLogger = createStartupLogger(licensePlate);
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

    protected abstract Single<TLActivityMessageReturn> handleMessage(MPFIntermidateMessage intermidateMessage);

    /**
     * Abstract method to get annotations for reactive or nonreactive activity handlers
     * @return Try of TLMessageHandler
     */
    protected abstract Try<TLMessageHandler> getAnnotationInformation();

    /**
     * Create logger to be used on start up.
     *
     * @param licensePlate License plate
     * @return ContextLogger
     */
    private ContextLogger createStartupLogger(String licensePlate) {
        return Utils.createLogger("default", "startup", "prometheus",
                this.getClass(), licensePlate, moduleContext);
    }

    @Override
    public Single<List<MessageInternal>> processMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.just(mpfIntermidateMessage)
                .map(this::preProcess)
                .flatMap(this::handleMessage)
                .flatMap(activityMessageReturn -> postProcess(mpfIntermidateMessage, activityMessageReturn))
                .map(List::of);
    }

    private MPFIntermidateMessage preProcess(MPFIntermidateMessage mpfIntermidateMessage) {
        return mpfIntermidateMessage;
    }

    private Single<MessageInternal> postProcess(MPFIntermidateMessage mpfIntermidateMessage,
                                                TLActivityMessageReturn activityMessageReturn) {
        if (activityMessageReturn.isError()) {
            return handleErrorReturn(mpfIntermidateMessage, (TLActivityMessageReturnError)activityMessageReturn);
        } else {
            return handleSuccessReturn(mpfIntermidateMessage, (TLActivityMessageReturnSuccess)activityMessageReturn);
        }
    }

    // TODO handle error
    protected Single<MessageInternal> handleErrorReturn(MPFIntermidateMessage mpfIntermidateMessage,
                                                        TLActivityMessageReturnError activityMessageReturnError) {

        return Single.just(mpfIntermidateMessage.getMessageInternal());
    }

    protected Single<MessageInternal> handleSuccessReturn(MPFIntermidateMessage mpfIntermidateMessage,
                                                          TLActivityMessageReturnSuccess activityMessageReturnSuccess) {
        return ActivityMessageUtils.createActivityMessageInternal(
                mpfIntermidateMessage.getMessageInternal(),
                activityMessageReturnSuccess
        );
    }
}
