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
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLActivityMessageReturn;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnError;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLMessageErrorType;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.repo.TLActivityHandlersRepo;
import com.tracelink.dnp.sdk.mpf.utils.ActivityMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.utils.PojoSchemaUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Single;
import io.reactivex.functions.Function;
import io.vertx.reactivex.core.Vertx;
import org.jetbrains.annotations.NotNull;
import org.reactivestreams.Publisher;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The class for BaseActivityProcessor that has common methods for both rx and non-rx ActivityProcessor
 */
public abstract class DnpBaseActivityProcessor implements TLMessageProcessor {

    protected TLActivityHandlersRepo activityHandlersRepo;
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

    protected abstract Single<TLActivityMessageReturnSuccess> handleMessage(MPFIntermidateMessage intermidateMessage);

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
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunction(defaultLogger))
                .flatMap(activityMessageReturn -> postProcess(mpfIntermidateMessage, activityMessageReturn))
                .map(List::of);
    }

    private MPFIntermidateMessage preProcess(MPFIntermidateMessage mpfIntermidateMessage) {
        return decodePayload(mpfIntermidateMessage).map(decodedPayload -> {
            mpfIntermidateMessage.setPayload(decodedPayload);
            return mpfIntermidateMessage;
        }).blockingGet();
    }

    // A place holder method that can be extended to have more logic, like marking metrics
    private Single<MessageInternal> postProcess(MPFIntermidateMessage mpfIntermidateMessage,
                                                TLActivityMessageReturnSuccess activityMessageReturnSuccess) {
        return handleSuccessReturn(mpfIntermidateMessage, activityMessageReturnSuccess);
    }

    protected Single<MessageInternal> handleSuccessReturn(MPFIntermidateMessage mpfIntermidateMessage,
                                                          TLActivityMessageReturnSuccess activityMessageReturnSuccess) {
        return ActivityMessageUtils.createActivityMessageInternal(
                mpfIntermidateMessage.getMessageInternal(),
                activityMessageReturnSuccess
        );
    }


    private Single<TLObject> decodePayload(MPFIntermidateMessage mpfIntermidateMessage) {

        return Single.fromCallable(() -> mpfIntermidateMessage.getMessageInternal()
                .getMpfHeaderInternal().getPayloadSchemaName())
                .map(PojoSchemaUtils::getFullClassName)
                .map(moduleContext.getModuleClassLoader()::loadClass)
                .onErrorResumeNext(err ->
                        Single.error(new MPFInternalServerErrorException("Failed to load payload class", err)))
                .flatMap(payloadClazz -> Json.decodeValue(mpfIntermidateMessage.getMessageInternal().getPayload(),
                        payloadClazz).toSingle())
                .map(TLObject.class::cast)
                .onErrorResumeNext(err ->
                        Single.error(new MPFBadRequestException("Payload schema doesn't match configured schema"))
                );

    }
}
