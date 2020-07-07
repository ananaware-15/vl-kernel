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
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnError;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpDeciderProcessorRx;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.repo.TLDecidersRepo;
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
 * The class for BaseDeciderProcessor that has common methods for both rx and non-rx DeciderProcessor
 */
public abstract class DnpBaseDeciderProcessor implements TLMessageProcessor {

    private TLDecidersRepo decidersRepo;
    protected ContextLogger defaultLogger;

    protected final Vertx vertx;
    protected final ExecutorService threadPool;
    protected final JsonObject moduleConfig;
    protected final ModuleContext moduleContext;

    protected DnpBaseDeciderProcessor(Vertx vertx,
                                      ExecutorService threadPool,
                                      JsonObject moduleConfig,
                                      ModuleContext moduleContext,
                                      String licensePlate) {

        this.decidersRepo = TLDecidersRepo.getInstance();
        this.vertx = vertx;
        this.threadPool = threadPool;
        this.moduleConfig = moduleConfig;
        this.moduleContext = moduleContext;
        this.defaultLogger = createStartupLogger(licensePlate);
    }

    /**
     * Register decider processor
     *
     * @param context - TLContext
     * @return Completable
     */
    @Override
    public Completable register(TLContext context) {
        return Completable.fromRunnable(() -> decidersRepo.addDecider(this));
    }

    /**
     * Un-Register decider processor
     *
     * @param context - TLContext
     * @return Completable
     */
    @Override
    public Completable unregister(TLContext context) {
        return Completable.fromRunnable(() -> decidersRepo.removeDecider(this));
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
        return Utils.createLogger(vertx, "default", "startup", "prometheus",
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

    protected abstract Single<TLDeciderMessageReturn> handleMessage(MPFIntermidateMessage intermidateMessage);

    @Override
    public Single<List<MessageInternal>> processMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.just(mpfIntermidateMessage)
                .map(this::preProcess)
                .flatMap(this::handleMessage)
                .flatMap(deciderMessageReturn -> postProcess(mpfIntermidateMessage, deciderMessageReturn))
                .doOnSuccess(list -> {
                    System.out.println("processMessage completed: " + list);
                })
                .doOnError(err -> {
                    System.out.println("processMessage err: " + err);
                });
    }

    // TODO remove message client for message handler
    private TLContext buildContext(MessageInternal messageInternal) {
        if (this instanceof DnpDeciderProcessor) {
            var headers = MessageUtils.getHeadersFromMessage(messageInternal.getDnpMessageHeaderInternal());
            return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX)
                    .withConfig(moduleConfig)
                    .withHeader(headers)
                    .withLogger(createLoggerForHandler(headers, vertx,
                            decidersRepo.getDecider(getFQN()).getClass().getSimpleName(), moduleContext))
                    .withModuleContext(moduleContext)
                    .withVertx(vertx)
                    .build();
        } else if (this instanceof DnpDeciderProcessorRx) {
            var headers = MessageUtils.getHeadersFromMessage(messageInternal.getDnpMessageHeaderInternal());
            return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                    .withConfig(moduleConfig)
                    .withHeader(MessageUtils.getHeadersFromMessage(messageInternal.getDnpMessageHeaderInternal()))
                    .withLogger(createLoggerForHandler(headers, vertx,
                            decidersRepo.getDecider(getFQN()).getClass().getSimpleName(), moduleContext))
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
                                                      TLDeciderMessageReturn deciderMessageReturn) {
        if (deciderMessageReturn.isError()) {
            return handleErrorReturn(mpfIntermidateMessage, (TLDeciderMessageReturnError) deciderMessageReturn);
        } else {
            return handleSuccessReturn(mpfIntermidateMessage, (TLDeciderMessageReturnSuccess) deciderMessageReturn);
        }
    }

    // TODO handle error
    private Single<List<MessageInternal>> handleErrorReturn(MPFIntermidateMessage mpfIntermidateMessage,
                                                            TLDeciderMessageReturnError deciderMessageReturnError) {

        return Single.just(List.of(mpfIntermidateMessage.getMessageInternal()));
    }

    private Single<List<MessageInternal>> handleSuccessReturn(MPFIntermidateMessage mpfIntermidateMessage,
                                                              TLDeciderMessageReturnSuccess
                                                                      deciderMessageReturnSuccess) {
        // TODO Check null, map to standard error exception
        TLDeciderMessage deciderMessage = deciderMessageReturnSuccess.getDeciderMessage();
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
            System.out.println("zipWith inside: " + decision + " : " + facts);

            List<MessageInternal> messageInternals = new ArrayList<>();
            messageInternals.addAll(facts);
            messageInternals.add(decision);
            facts.add(decision);
            return messageInternals;
        })
                .doOnSuccess(list -> {
                    System.out.println("zipWith completed: " + list);
                })
                .doOnError(err -> {
                    System.out.println("zipWith err: " + err);
                });
    }
}
