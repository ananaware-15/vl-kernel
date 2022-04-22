/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.common;

import com.google.common.collect.Lists;
import com.jayway.jsonpath.DocumentContext;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.configuration.BusinessContextConfiguration;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLStartProcessingMessage;
import com.tracelink.dnp.sdk.handlers.events.DnpEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpIntermediateRequest;
import com.tracelink.dnp.sdk.handlers.messages.DnpActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpNotificationProcessor;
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
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.json.Json;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.io.FilenameUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.oracle.truffle.js.builtins.RegExpBuiltins.RegExpBuiltin.input;


/**
 * The class for BaseNotificationProcessor that has common methods for both rx and non-rx NotificationProcessor
 */
public abstract class DnpBaseNotificationProcessor extends DnpBaseMessageProcessor<TLNotificationMessageReturnSuccess> {

    protected static final String MESSAGE_HANDLER_TYPE_NOTIFICATION_TIMER_TAG_VALUE = "notification";

    protected DnpBaseNotificationProcessor(DnpMessageProcessorBuilder builder) {
        super(builder);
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

    @Override
    public Single<List<MessageInternal>> processMessage(MPFIntermidateMessage mpfIntermidateMessage) {
        return Single.just(mpfIntermidateMessage)
                .flatMap(this::appendChildLicensePlate)
                .flatMap(this::populateHeader)
                .flatMap(this::populateLogger)
                .flatMap(this::pushMessageToCallStack)
                .flatMap(im -> buildTlContext(getBuilderType(), im))
                .flatMap(message -> {
                    Timer.Sample sample = Timer.start();
                    return preProcess(message)
                            .doOnEvent((resp, ex) -> sample.stop(preProcessingTimer));
                })
                .flatMap(this::handleMessageBase)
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
                getTranslateClient(mpfIntermidateMessage)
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
                                            disableTranslation ? Optional.empty() : Optional.of(translateClient)
                                    );
                                }).toList());

        Single<List<MessageInternal>> factsInternal =  getTranslateClient(mpfIntermidateMessage)
                .flatMap(translateClient -> Single.just(factMessages)
                        .flatMapObservable(Observable::fromIterable)
                        .flatMapSingle(tlFactMessage -> {
                            MessageInternal messageInternal = mpfIntermidateMessage.getMessageInternal().clone();
                            return NotificationMessageUtils.createFactMessageInternal(
                                    this.defaultLogger,
                                    messageInternal.getDnpMessageHeaderInternal(),
                                    tlFactMessage.getMessageType(),
                                    tlFactMessage.getPayload(),
                                    disableTranslation ? Optional.empty() : Optional.of(translateClient)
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
