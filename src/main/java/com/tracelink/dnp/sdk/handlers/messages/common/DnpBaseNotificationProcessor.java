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
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLStartProcessingMessage;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLNotificationHandlersRepo;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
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


/**
 * The class for BaseNotificationProcessor that has common methods for both rx and non-rx NotificationProcessor
 */
public abstract class DnpBaseNotificationProcessor extends DnpBaseMessageProcessor {
    protected ContextLogger defaultLogger;

    protected final Vertx vertx;
    protected final ExecutorService threadPool;
    protected final JsonObject moduleConfig;
    protected final ModuleContext moduleContext;

    protected DnpBaseNotificationProcessor(DnpMessageProcessorBuilder builder) {
        super(builder);
        this.vertx = builder.getVertx();
        this.threadPool = builder.getThreadPool();
        this.moduleConfig = builder.getConfig();
        this.moduleContext =  builder.getModuleContext();
        this.defaultLogger = createStartupLogger(builder.getLicensePlate());
    }

    /**
     * Register notification processor
     *
     * @param context - TLContext
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @return Completable
     */
    @Override
    public Completable register(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable
                .fromRunnable(() -> messageHandlerRegistry.getNotificationHandlers().addNotificationHandler(this))
                .andThen(Completable.fromRunnable(() -> {
                    messageHandlerRegistry.getNotificationHandlers()
                            .addNotificationMessageService(messageService, messageType);
                }));
    }

    /**
     * Un-Register notification processor
     *
     * @param context - TLContext
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @return Completable
     */
    @Override
    public Completable unregister(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable.fromRunnable(() ->
                messageHandlerRegistry.getNotificationHandlers().removeNotificationHandler(this)
        );
    }

    /**
     * Get prefix for notification handler
     *
     * @return prefix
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
        return Utils.createLogger("default", "startup", "prometheus",
                this.getClass(), licensePlate, moduleContext);
    }

    /**
     * Abstract method to get annotations for reactive or nonreactive notification handlers
     *
     * @return Try of TLMessageHandler
     */
    protected abstract Try<TLMessageHandler> getAnnotationInformation();

    protected abstract Single<TLNotificationMessageReturnSuccess> handleMessage(MPFIntermidateMessage
                                                                                        intermidateMessage);

    @Override
    public Single<List<MessageInternal>> processMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.just(mpfIntermidateMessage)
                .flatMap(this::preProcess)
                .flatMap(this::handleMessage)
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunction(defaultLogger))
                .flatMap(notificationMessageReturn -> postProcess(mpfIntermidateMessage, notificationMessageReturn));

    }

    protected Single<MPFIntermidateMessage> preProcess(MPFIntermidateMessage mpfIntermidateMessage) {
        String topicName = mpfIntermidateMessage.getMessageInternal().getMpfHeaderInternal().getPayloadSchemaName();
        String appName = moduleContext.getAppName();
        return MessageUtils.decodePayload(mpfIntermidateMessage, moduleContext).map(decodedPayload -> {
            mpfIntermidateMessage.setPayload(decodedPayload);
            return mpfIntermidateMessage;
        }).flatMap(message ->
            JsonSchemaManager.getInstance(moduleContext)
                    .validateJson(vertx, appName, message.getMessageInternal().getPayload(),
                            topicName, this.defaultLogger).toSingleDefault(message));
    }

    // A place holder method that can be extended to have more logic, like marking metrics
    private Single<List<MessageInternal>> postProcess(MPFIntermidateMessage mpfIntermidateMessage,
                                                      TLNotificationMessageReturnSuccess notificationMessageReturn) {

        return handleSuccessReturn(mpfIntermidateMessage, notificationMessageReturn);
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
