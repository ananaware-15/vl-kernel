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
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnError;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLStartProcessingMessage;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MPFMessageInternal;
import com.tracelink.dnp.sdk.mpf.repo.TLNotificationHandlersRepo;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.ArrayList;
import java.util.List;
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

    private ContextLogger createLogger(String licensePlate) {
        return Utils.createLogger(vertx, "default", "startup", "prometheus",
                this.getClass(), licensePlate, moduleContext);
    }

    /**
     * Abstract method to get annotations for reactive or nonreactive notification handlers
     * @return Try of TLMessageHandler
     */
    protected abstract Try<TLMessageHandler> getAnnotationInformation();

    protected abstract Single<TLNotificationMessageReturn> handleMessage(MPFIntermidateMessage intermidateMessage);

    @Override
    public Single<List<MPFMessageInternal>> processMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.just(mpfIntermidateMessage)
                .map(this::preProcess)
                .flatMap(this::handleMessage)
                .flatMap(notificationMessageReturn -> postProcess(mpfIntermidateMessage, notificationMessageReturn));

    }

    // TODO pre process
    private MPFIntermidateMessage preProcess(MPFIntermidateMessage mpfIntermidateMessage) {
        return mpfIntermidateMessage;
    }

    private Single<List<MPFMessageInternal>> postProcess(MPFIntermidateMessage mpfIntermidateMessage,
                                                            TLNotificationMessageReturn notificationMessageReturn) {

        if (notificationMessageReturn.isError()) {
            return handleErrorReturn(mpfIntermidateMessage, (TLNotificationMessageReturnError) notificationMessageReturn);
        } else {
            return handleSuccessReturn(mpfIntermidateMessage, (TLNotificationMessageReturnSuccess) notificationMessageReturn);
        }
    }

    private Single<List<MPFMessageInternal>> handleErrorReturn(MPFIntermidateMessage mpfIntermidateMessage,
                                                                  TLNotificationMessageReturnError notificationMessageReturnError) {
        return Single.just(List.of(mpfIntermidateMessage.getMpfMessageInternal()));
    }

    private Single<List<MPFMessageInternal>> handleSuccessReturn(MPFIntermidateMessage mpfIntermidateMessage,
                                                                    TLNotificationMessageReturnSuccess notificationMessageReturnSuccess) {
        List<TLStartProcessingMessage> startProcessingMessages = notificationMessageReturnSuccess.getStartProcessingMessages();
        List<TLFactMessage> factMessages = notificationMessageReturnSuccess.getFacts();

        Single<List<MPFMessageInternal>> startsInternal = Single.just(startProcessingMessages)
                .flatMapObservable(Observable::fromIterable)
                .flatMapSingle(tlStartProcessingMessage -> {
                    MPFMessageInternal mpfMessageInternal = mpfIntermidateMessage.getMpfMessageInternal().clone();
                    return DeciderMessageUtils.createStartMessageInternal(mpfMessageInternal.getDnpMessageHeaderInternal(),
                            tlStartProcessingMessage.getMessageType(), tlStartProcessingMessage.getMessageService(),
                            tlStartProcessingMessage.getPayload());
                }).toList();

        Single<List<MPFMessageInternal>> factsInternal = Single.just(factMessages)
                .flatMapObservable(Observable::fromIterable)
                .flatMapSingle(tlFactMessage -> {
                    MPFMessageInternal mpfMessageInternal = mpfIntermidateMessage.getMpfMessageInternal().clone();
                    return NotificationMessageUtils.createFactMessageInternal(mpfMessageInternal.getDnpMessageHeaderInternal(),
                            tlFactMessage.getMessageType(), tlFactMessage.getPayload());
                }).toList();

        return startsInternal.zipWith(factsInternal, (starts, facts) -> {
            List<MPFMessageInternal> messageInternals = new ArrayList<>();
            messageInternals.addAll(starts);
            messageInternals.addAll(facts);
            return messageInternals;
        });
    }
}
