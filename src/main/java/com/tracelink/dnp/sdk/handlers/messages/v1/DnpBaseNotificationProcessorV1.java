/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.v1;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLStartProcessingMessage;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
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
public abstract class DnpBaseNotificationProcessorV1 extends DnpBaseMessageProcessorV1 {

    protected static final String MESSAGE_HANDLER_TYPE_NOTIFICATION_TIMER_TAG_VALUE = "notification";

    protected DnpBaseNotificationProcessorV1(DnpMessageProcessorV1Builder builder) {
        super(builder);
    }

    /**
     * Register notification processor
     *
     * @param context                - TLContext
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
     * @param context                - TLContext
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

    protected abstract Single<TLNotificationMessageReturnSuccess> handleMessage(MPFIntermediateMessageV1
                                                                                        intermediateMessage);

    @Override
    public Single<List<MPFPayloadBase>> processMessage(MPFIntermediateMessageBase intermediateMessage) {
        MPFIntermediateMessageV1 mpfIntermediateMessage = (MPFIntermediateMessageV1) intermediateMessage;
        return Single.just(mpfIntermediateMessage)
                .flatMap(this::appendChildLicensePlate)
                .flatMap(this::populateHeader)
                .flatMap(this::populateLogger)
                .flatMap(this::pushMessageToCallStack)
                .flatMap(im -> buildTlContext(getBuilderType(), mpfIntermediateMessage))
                .flatMap(message -> {
                    Timer.Sample sample = Timer.start();
                    return preProcess(message)
                            .doOnEvent((resp, ex) -> sample.stop(preProcessingTimer));
                })
                .flatMap(this::handleMessage)
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunction(defaultLogger))
                .flatMap(messageReturn -> {
                    Timer.Sample sample = Timer.start();
                    return postProcess(mpfIntermediateMessage, messageReturn)
                            .doOnEvent((messageInternals, throwable) -> sample.stop(postProcessingTimer));
                });

    }

    protected Single<MPFIntermediateMessageV1> preProcess(MPFIntermediateMessageV1 mpfIntermediateMessage) {
        String topicName = FilenameUtils.removeExtension(mpfIntermediateMessage
                .getMessageInternal()
                .getMpfHeaderInternal()
                .getPayloadSchemaName());
        String appName = moduleContext.getAppName();
        return MessageUtils.decodePayload(mpfIntermediateMessage, moduleContext).map(decodedPayload -> {
            mpfIntermediateMessage.setPayload(decodedPayload);
            return mpfIntermediateMessage;
        }).flatMap(message ->
                JsonSchemaManager.getInstance(moduleContext)
                        .validateJson(vertx, appName, message.getMessageInternal().getPayload(),
                                topicName, this.defaultLogger).toSingleDefault(message));
    }

    // A place holder method that can be extended to have more logic, like marking metrics
    private Single<List<MPFPayloadBase>> postProcess(MPFIntermediateMessageV1 mpfIntermediateMessage,
                                                     TLNotificationMessageReturnSuccess notificationMessageReturn
    ) {
        return handleSuccessReturn(mpfIntermediateMessage, notificationMessageReturn);
    }

    private Single<List<MPFPayloadBase>> handleSuccessReturn(MPFIntermediateMessageV1 mpfIntermediateMessage,
                                                             TLNotificationMessageReturnSuccess
                                                                          notificationMessageReturnSuccess) {
        List<TLStartProcessingMessage> startProcessingMessages = notificationMessageReturnSuccess
                .getStartProcessingMessages();
        List<TLFactMessage> factMessages = notificationMessageReturnSuccess.getFacts();

        Single<List<MessageInternal>> startsInternal =
                getTranslateClient(mpfIntermediateMessage)
                        .flatMap(translateClient -> Single.just(startProcessingMessages)
                                .flatMapObservable(Observable::fromIterable)
                                .flatMapSingle(tlStartProcessingMessage -> {
                                    MessageInternal messageInternal = mpfIntermediateMessage.getMessageInternal()
                                            .clone();
                                    return DeciderMessageUtils.createStartMessageInternal(
                                            this.defaultLogger,
                                            messageInternal.getDnpMessageHeaderInternal(),
                                            tlStartProcessingMessage.getMessageType(),
                                            tlStartProcessingMessage.getMessageService(),
                                            tlStartProcessingMessage.getPayload(),
                                            disableTranslate ? Optional.empty() : Optional.of(translateClient)
                                    );
                                }).toList());

        Single<List<MessageInternal>> factsInternal = getTranslateClient(mpfIntermediateMessage)
                .flatMap(translateClient -> Single.just(factMessages)
                        .flatMapObservable(Observable::fromIterable)
                        .flatMapSingle(tlFactMessage -> {
                            MessageInternal messageInternal = mpfIntermediateMessage.getMessageInternal().clone();
                            return NotificationMessageUtils.createFactMessageInternal(
                                    this.defaultLogger,
                                    messageInternal.getDnpMessageHeaderInternal(),
                                    tlFactMessage.getMessageType(),
                                    tlFactMessage.getPayload(),
                                    disableTranslate ? Optional.empty() : Optional.of(translateClient)
                            );
                        }).toList());

        return startsInternal.zipWith(factsInternal, (starts, facts) -> {
            List<MPFPayloadBase> messageInternals = new ArrayList<>();
            messageInternals.addAll(starts);
            messageInternals.addAll(facts);
            return messageInternals;
        });
    }
}
