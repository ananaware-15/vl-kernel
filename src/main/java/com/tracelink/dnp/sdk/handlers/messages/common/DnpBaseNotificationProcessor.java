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
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLStartProcessingMessage;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.io.FilenameUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;


/**
 * The class for BaseNotificationProcessor that has common methods for both rx and non-rx NotificationProcessor
 */
public abstract class DnpBaseNotificationProcessor extends DnpBaseMessageProcessor {

    protected static final String MESSAGE_HANDLER_TYPE_NOTIFICATION_TIMER_TAG_VALUE = "notification";

    private final Timer preProcessingTimer;
    private final Timer postProcessingTimer;

    protected DnpBaseNotificationProcessor(DnpMessageProcessorBuilder builder) {
        super(builder);

        //Metrics
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        preProcessingTimer = metricRegistry.timer(DnpBaseNotificationProcessor.class, "preprocess.latency");
        postProcessingTimer = metricRegistry.timer(DnpBaseNotificationProcessor.class, "postprocess.latency");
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
                .flatMap(this::appendChildLicensePlate)
                .flatMap(this::pushMessageToCallStack)
                .flatMap(mpfIntermidateMessage1 -> {
                    Timer.Sample sample = Timer.start();
                    return preProcess(mpfIntermidateMessage1)
                            .doOnEvent((resp, ex) -> sample.stop(preProcessingTimer));
                })
                .flatMap(this::handleMessage)
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunction(defaultLogger))
                .flatMap(notificationMessageReturn -> {
                    Timer.Sample sample = Timer.start();
                    return postProcess(mpfIntermidateMessage, notificationMessageReturn)
                            .doOnEvent((messageInternals, throwable) -> sample.stop(postProcessingTimer));
                });

    }

    protected Single<MPFIntermidateMessage> preProcess(MPFIntermidateMessage mpfIntermidateMessage) {
        String topicName = FilenameUtils.removeExtension(mpfIntermidateMessage
                .getMessageInternal()
                .getMpfHeaderInternal()
                .getPayloadSchemaName());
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

        Single<List<MessageInternal>> startsInternal =
                getTargetArgs(mpfIntermidateMessage)
                        .flatMap(translateClient -> Single.just(startProcessingMessages)
                                .flatMapObservable(Observable::fromIterable)
                                .flatMapSingle(tlStartProcessingMessage -> {
                                    MessageInternal messageInternal = mpfIntermidateMessage.getMessageInternal()
                                            .clone();
                                    return DeciderMessageUtils.createStartMessageInternal(
                                            this.defaultLogger,
                                            messageInternal.getDnpMessageHeaderInternal(),
                                            tlStartProcessingMessage.getMessageType(),
                                            tlStartProcessingMessage.getMessageService(),
                                            tlStartProcessingMessage.getPayload(),
                                            Optional.of(translateClient)
                                    );
                                }).toList());

        Single<List<MessageInternal>> factsInternal =  getTargetArgs(mpfIntermidateMessage)
                .flatMap(translateClient -> Single.just(factMessages)
                        .flatMapObservable(Observable::fromIterable)
                        .flatMapSingle(tlFactMessage -> {
                            MessageInternal messageInternal = mpfIntermidateMessage.getMessageInternal().clone();
                            return NotificationMessageUtils.createFactMessageInternal(
                                    this.defaultLogger,
                                    messageInternal.getDnpMessageHeaderInternal(),
                                    tlFactMessage.getMessageType(),
                                    tlFactMessage.getPayload(),
                                    Optional.of(translateClient)
                            );
                        }).toList());

        return startsInternal.zipWith(factsInternal, (starts, facts) -> {
            List<MessageInternal> messageInternals = new ArrayList<>();
            messageInternals.addAll(starts);
            messageInternals.addAll(facts);
            return messageInternals;
        });
    }
}
