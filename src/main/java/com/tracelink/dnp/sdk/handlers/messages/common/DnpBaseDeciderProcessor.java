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
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.repo.TLDecidersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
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
 * The class for BaseDeciderProcessor that has common methods for both rx and non-rx DeciderProcessor
 */
public abstract class DnpBaseDeciderProcessor extends DnpBaseMessageProcessor {
    protected ContextLogger defaultLogger;

    protected final Vertx vertx;
    protected final ExecutorService threadPool;
    protected final JsonObject moduleConfig;
    protected final ModuleContext moduleContext;

    protected DnpBaseDeciderProcessor(DnpMessageProcessorBuilder builder) {
        super(builder);
        this.vertx = builder.getVertx();
        this.threadPool = builder.getThreadPool();
        this.moduleConfig = builder.getConfig();
        this.moduleContext = builder.getModuleContext();
        this.defaultLogger = createStartupLogger(builder.getLicensePlate());
    }

    /**
     * Register decider processor
     *
     * @param context - TLContext
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @return Completable
     */
    @Override
    public Completable register(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable.fromRunnable(() -> messageHandlerRegistry.getDeciderHandlers().addDecider(this))
                .andThen(Completable.fromRunnable(() ->
                        messageHandlerRegistry.getDeciderHandlers()
                                .addDeciderMessageService(messageService, messageType)
                ));
    }

    /**
     * Un-Register decider processor
     *
     * @param context - TLContext
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @return Completable
     */
    @Override
    public Completable unregister(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable.fromRunnable(() -> messageHandlerRegistry.getDeciderHandlers().removeDecider(this));
    }

    /**
     * Abstract method to get annotations for reactive or nonreactive deciders
     *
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

    /**
     * Get prefix for decider
     *
     * @return prefix
     */
    @Override
    public String getPrefix() {
        return moduleContext.getPrefix();
    }

    protected abstract Single<TLDeciderMessageReturnSuccess> handleMessage(MPFIntermidateMessage intermidateMessage);

    @Override
    public Single<List<MessageInternal>> processMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.just(mpfIntermidateMessage)
                .flatMap(this::preProcess)
                .flatMap(this::handleMessage)
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunction(defaultLogger))
                .flatMap(deciderMessageReturn -> postProcess(mpfIntermidateMessage, deciderMessageReturn));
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
                                                      TLDeciderMessageReturn deciderMessageReturn) {

        return handleSuccessReturn(mpfIntermidateMessage, (TLDeciderMessageReturnSuccess) deciderMessageReturn);
    }

    private Single<List<MessageInternal>> handleSuccessReturn(MPFIntermidateMessage mpfIntermidateMessage,
                                                              TLDeciderMessageReturnSuccess
                                                                      deciderMessageReturnSuccess) {
        TLDeciderMessage deciderMessage = deciderMessageReturnSuccess.getDeciderMessage();
        if (deciderMessage == null) {
            return Single.error(new MPFBadRequestException("deciderMessage is empty"));
        }
        List<TLFactMessage> factMessages = deciderMessageReturnSuccess.getFacts();

        Single<List<MessageInternal>> factsInternal = Single.just(factMessages)
                .flatMapObservable(Observable::fromIterable)
                .flatMapSingle(tlFactMessage -> {
                    MessageInternal messageInternal = mpfIntermidateMessage.getMessageInternal().clone();
                    return NotificationMessageUtils.createFactMessageInternal(
                            messageInternal.getDnpMessageHeaderInternal(),
                            tlFactMessage.getMessageType(),
                            tlFactMessage.getPayload()
                    );
                })
                .toList();

        Single<MessageInternal> decisionInternal = Single.just(deciderMessage)
                .flatMap(tlDeciderMessage -> {
                    MessageInternal messageInternal = mpfIntermidateMessage.getMessageInternal().clone();
                    return DeciderMessageUtils.createDecisionMessageInternal(messageInternal, tlDeciderMessage);
                });

        return decisionInternal.zipWith(factsInternal, (decision, facts) -> {
            List<MessageInternal> messageInternals = new ArrayList<>();
            messageInternals.addAll(facts);
            messageInternals.add(decision);
            facts.add(decision);
            return messageInternals;
        });
    }
}
