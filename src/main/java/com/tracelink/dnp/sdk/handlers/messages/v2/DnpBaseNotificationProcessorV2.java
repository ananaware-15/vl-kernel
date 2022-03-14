/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLNotificationReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;

/**
 * The class for BaseNotificationProcessor that has common methods for both rx and non-rx NotificationProcessor
 * Created by itopping 17Dec2021
 */
public abstract class DnpBaseNotificationProcessorV2 extends DnpBaseMessageProcessorV2 {

    protected static final String MESSAGE_HANDLER_TYPE_NOTIFICATION_TIMER_TAG_VALUE = "notification";

    protected DnpBaseNotificationProcessorV2(DnpMessageProcessorV2Builder builder) {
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

    protected abstract <T extends TLObject> Single<TLNotificationReturnV2> handleMessage(
            MPFIntermediateMessageV2 intermediateMessage, T payload);

    @Override
    public Single<List<MPFPayloadBase>> processMessage(MPFIntermediateMessageBase intermediateMessage) {
        MPFIntermediateMessageV2 messageV2 = (MPFIntermediateMessageV2) intermediateMessage;
        return Single.just(messageV2)
                .flatMap(this::updateHeaders)
                .flatMap(this::populateLogger)
                .flatMap(this::pushMessageToCallStack)
                .flatMap(im -> buildTlContext(getBuilderType(), im))
                .flatMap(message -> {
                    Timer.Sample sample = Timer.start();
                    return preProcess(message)
                            .doOnEvent((resp, ex) -> sample.stop(preProcessingTimer));
                })
                .flatMap(intMessage -> handleMessage(intMessage, intMessage.getDecodedPayload()))
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunctionV2(defaultLogger))
                .flatMap(notificationReturn -> {
                    Timer.Sample sample = Timer.start();
                    return postProcess(messageV2, notificationReturn)
                            .doOnEvent((messageInternals, throwable) -> sample.stop(postProcessingTimer));
                });
    }

    protected Single<MPFIntermediateMessageV2> preProcess(MPFIntermediateMessageV2 mpfIntermediateMessage) {
        return decodeAndValidatePayload(mpfIntermediateMessage);
    }

    private Single<List<MPFPayloadBase>> postProcess(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                     TLNotificationReturnV2 notificationReturn) {
        return handleSuccessReturn(mpfIntermediateMessage, notificationReturn);
    }

    private Single<List<MPFPayloadBase>> handleSuccessReturn(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                             TLNotificationReturnV2 notificationReturn) {
        List<TLRequestMessageV2> requestMessages = notificationReturn.getRequestList();
        List<TLFactMessageV2> factMessages = notificationReturn.getFactList();

        Single<List<Message>> startsInternal = getTranslateClient(mpfIntermediateMessage)
                .flatMap(translateClient -> Single.just(requestMessages)
                        .flatMapObservable(Observable::fromIterable)
                        .flatMapSingle(tlRequestMessage -> RequestMessageUtils.validateRequest(
                                        tlRequestMessage.getMessageType(),
                                        tlRequestMessage.getMessageService(),
                                        tlRequestMessage.getPayload())
                                .andThen(Single.defer(() -> RequestMessageUtils.createRequestMessage(
                                        this.defaultLogger,
                                        tlRequestMessage.getMessageType(),
                                        tlRequestMessage.getMessageService(),
                                        tlRequestMessage.getPayload(),
                                        mpfIntermediateMessage.getUpdatedHeader(),
                                        disableTranslate ? Optional.empty() : Optional.of(translateClient),
                                        mpfIntermediateMessage.getMessage().getStack()
                                )))).toList());

        Single<List<Message>> factsInternal = getTranslateClient(mpfIntermediateMessage)
                .flatMap(translateClient -> Single.just(factMessages)
                        .flatMapObservable(Observable::fromIterable)
                        .flatMapSingle(tlFactMessage -> NotificationMessageUtils.validateFact(
                                        tlFactMessage.getMessageType(),
                                        tlFactMessage.getPayload())
                                .flatMap(ign -> NotificationMessageUtils.createFactMessage(
                                        this.defaultLogger,
                                        tlFactMessage.getMessageType(),
                                        tlFactMessage.getPayload(),
                                        mpfIntermediateMessage.getUpdatedHeader(),
                                        disableTranslate ? Optional.empty() : Optional.of(translateClient)
                                ))).toList());
        //TODO Replace MessageUtils.createDNPMessageHeader once we get rid of DNPMessageHeaderInternal
        DNPMessageHeaderInternal messageHeaderInternal =
                MessageUtils.createDNPMessageHeader(mpfIntermediateMessage.getUpdatedHeader());
        String messageProcessingId = mpfIntermediateMessage.getMessage().getMessageProcessingId();
        // TODO TLNK-49090 Replace getMessagePublishedTime with messageProcessingStartedTime
        long messageProcessingStartedTime = mpfIntermediateMessage.getMessage().getMessagePublishedTime();
        // TODO TLNK-39503 Update the history and child list of the s3 object.
        return mpfS3Helper.getMPFMessageFromS3(messageProcessingId, messageHeaderInternal,
                        messageProcessingStartedTime, mpfS3Client)
                .map(s3Object -> mpfS3Helper.saveMPFMessageToS3(s3Object, messageHeaderInternal,
                        messageProcessingId, messageProcessingStartedTime, mpfS3Client))
                .doOnSuccess(s3Id -> defaultLogger.info("Successfully updated message with s3 object id {}", s3Id))
                .doOnError(err -> defaultLogger.error("Failed to update message {}", messageProcessingId, err))
                .ignoreElement()
                .onErrorComplete()
                .andThen(startsInternal.zipWith(factsInternal, (starts, facts) -> {
                    List<MPFPayloadBase> messageInternals = new ArrayList<>();
                    messageInternals.addAll(starts);
                    return messageInternals;
                }));
    }
}
