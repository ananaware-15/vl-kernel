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
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.DnpNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpNotificationProcessorRx;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.repo.TLNotificationHandlersRepo;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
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

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.buildMpfContext;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createLoggerForHandler;

/**
 * The class for BaseNotificationProcessor that has common methods for both rx and non-rx NotificationProcessor
 */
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
        this.defaultLogger = createStartupLogger(licensePlate);
    }

    /**
     * Register notification processor
     * @param context   - TLContext
     * @return Completable
     */
    @Override
    public Completable register(TLContext context) {
        return Completable.fromRunnable(() ->
                notificationHandlersRepo.addNotificationHandler(this)
        );
    }

    /**
     * Un-Register notification processor
     * @param context   - TLContext
     * @return Completable
     */
    @Override
    public Completable unregister(TLContext context) {
        return Completable.fromRunnable(() ->
                notificationHandlersRepo.removeNotificationHandler(this)
        );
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
     * Create logger to be used on start up.
     *
     * @param licensePlate License plate
     * @return ContextLogger
     */
    private ContextLogger createStartupLogger(String licensePlate) {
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
    public Single<List<MessageInternal>> processMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.just(mpfIntermidateMessage)
                .map(this::preProcess)
                .flatMap(this::handleMessage)
                .flatMap(notificationMessageReturn -> postProcess(mpfIntermidateMessage, notificationMessageReturn));

    }

    // TODO remove message client for message handler
    private TLContext buildContext(MessageInternal messageInternal) {
        if (this instanceof DnpNotificationProcessor) {
            var headers = MessageUtils.getHeadersFromMessage(messageInternal.getDnpMessageHeaderInternal());
            return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX)
                    .withConfig(moduleConfig)
                    .withHeader(headers)
                    .withLogger(createLoggerForHandler(headers, vertx,
                            notificationHandlersRepo.getNotificationHandler(getFQN()).getClass().getSimpleName(),
                            moduleContext))
                    .withModuleContext(moduleContext)
                    .withVertx(vertx)
                    .build();
        } else if (this instanceof DnpNotificationProcessorRx) {
            var headers = MessageUtils.getHeadersFromMessage(messageInternal.getDnpMessageHeaderInternal());
            return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                    .withConfig(moduleConfig)
                    .withHeader(MessageUtils.getHeadersFromMessage(messageInternal.getDnpMessageHeaderInternal()))
                    .withLogger(createLoggerForHandler(headers, vertx,
                            notificationHandlersRepo.getNotificationHandler(getFQN()).getClass().getSimpleName(),
                            moduleContext))
                    .withModuleContext(moduleContext)
                    .withVertx(vertx)
                    .build();
        } else {
            throw new IllegalArgumentException("invalid message processor");
        }
    }

    private MPFIntermidateMessage preProcess(MPFIntermidateMessage mpfIntermidateMessage) {
        mpfIntermidateMessage.setContext(buildContext(mpfIntermidateMessage.getMessageInternal()));
        mpfIntermidateMessage.setMpfContext(buildMpfContext(mpfIntermidateMessage.getMessageInternal()));
        return mpfIntermidateMessage;
    }

    private Single<List<MessageInternal>> postProcess(MPFIntermidateMessage mpfIntermidateMessage,
                                                      TLNotificationMessageReturn notificationMessageReturn) {

        if (notificationMessageReturn.isError()) {
            return handleErrorReturn(mpfIntermidateMessage,
                    (TLNotificationMessageReturnError) notificationMessageReturn);
        } else {
            return handleSuccessReturn(mpfIntermidateMessage,
                    (TLNotificationMessageReturnSuccess) notificationMessageReturn);
        }
    }

    private Single<List<MessageInternal>> handleErrorReturn(MPFIntermidateMessage mpfIntermidateMessage,
                                                            TLNotificationMessageReturnError
                                                                    notificationMessageReturnError) {
        return Single.just(List.of(mpfIntermidateMessage.getMessageInternal()));
    }

    private Single<List<MessageInternal>> handleSuccessReturn(MPFIntermidateMessage mpfIntermidateMessage,
                                                              TLNotificationMessageReturnSuccess
                                                                      notificationMessageReturnSuccess) {
        List<TLStartProcessingMessage> startProcessingMessages = notificationMessageReturnSuccess
                .getStartProcessingMessages();
        List<TLFactMessage> factMessages = notificationMessageReturnSuccess.getFacts();

        Single<List<MessageInternal>> startsInternal = Single.just(startProcessingMessages)
                .flatMapObservable(Observable::fromIterable)
                .flatMapSingle(tlStartProcessingMessage -> {
                    MessageInternal messageInternal = mpfIntermidateMessage.getMessageInternal().clone();
                    return DeciderMessageUtils.createStartMessageInternal(
                            messageInternal.getDnpMessageHeaderInternal(),
                            tlStartProcessingMessage.getMessageType(),
                            tlStartProcessingMessage.getMessageService(),
                            tlStartProcessingMessage.getPayload()
                    );
                }).toList();

        Single<List<MessageInternal>> factsInternal = Single.just(factMessages)
                .flatMapObservable(Observable::fromIterable)
                .flatMapSingle(tlFactMessage -> {
                    MessageInternal messageInternal = mpfIntermidateMessage.getMessageInternal().clone();
                    return NotificationMessageUtils.createFactMessageInternal(
                            messageInternal.getDnpMessageHeaderInternal(),
                            tlFactMessage.getMessageType(),
                            tlFactMessage.getPayload()
                    );
                }).toList();

        return startsInternal.zipWith(factsInternal, (starts, facts) -> {
            List<MessageInternal> messageInternals = new ArrayList<>();
            messageInternals.addAll(starts);
            messageInternals.addAll(facts);
            return messageInternals;
        });
    }
}
