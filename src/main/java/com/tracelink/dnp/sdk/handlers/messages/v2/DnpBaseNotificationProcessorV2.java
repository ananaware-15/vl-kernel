/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLNotificationReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInSingle;

/**
 * The class for BaseNotificationProcessor that has common methods for both rx and non-rx NotificationProcessor
 * Created by itopping 17Dec2021
 */
public abstract class DnpBaseNotificationProcessorV2 extends DnpBaseMessageProcessorV2<TLNotificationReturnV2> {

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
                .andThen(Completable.fromRunnable(() -> messageHandlerRegistry.getNotificationHandlers()
                        .addNotificationMessageService(messageService, messageType)));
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
                .flatMap(message -> wrapMetricInSingle(preProcess(message),preProcessingTimer))
                .flatMap(intMessage -> handleMessageBase(intMessage, intMessage.getDecodedPayload()))
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunctionV2(defaultLogger))
                .flatMap(notificationReturn -> wrapMetricInSingle(postProcess(messageV2, notificationReturn),
                        postProcessingTimer));
    }

    protected Single<MPFIntermediateMessageV2> preProcess(MPFIntermediateMessageV2 mpfIntermediateMessage) {
        return decodeAndValidatePayload(mpfIntermediateMessage);
    }

    private Single<List<MPFPayloadBase>> postProcess(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                     TLNotificationReturnV2 notificationReturn) {
        return updateMessageHeaderInternalFromContext(mpfIntermediateMessage)
                .flatMap(intermediateMessage -> handleSuccessReturn(mpfIntermediateMessage, notificationReturn));
    }

    private Single<List<MPFPayloadBase>> handleSuccessReturn(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                             TLNotificationReturnV2 notificationReturn) {
        List<TLRequestMessageV2> requestMessages = notificationReturn.getRequestList();
        List<TLFactMessageV2> factMessages = notificationReturn.getFactList();
        List<TLTimerMessageV2> timerMessages = notificationReturn.getTimerList();
        Single<TranslateClient> translatedClient = getTranslateClient(mpfIntermediateMessage);

        Single<List<Message>> startsInternal = getStartsListMessages(translatedClient,
                mpfIntermediateMessage, requestMessages);

        Single<List<Message>> factsInternal = getFactListMessages(translatedClient,
                mpfIntermediateMessage, factMessages);

        Single<List<Message>> timersInternal = getTimerListMessages(translatedClient, timerMessages,
                mpfIntermediateMessage);

        return Single.zip(factsInternal, startsInternal, timersInternal,  (starts, facts, timers) -> {
            List<MPFPayloadBase> messageInternals = new ArrayList<>();
            messageInternals.addAll(starts);
            messageInternals.addAll(facts);
            messageInternals.addAll(timers);
            return messageInternals;
        });
    }

    private Single<List<Message>> getStartsListMessages(Single<TranslateClient> translatedClient,
                                                      MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                        List<TLRequestMessageV2> requestMessages) {
        return
                translatedClient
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
                                                new ArrayList<>()
                                        )))).toList());
    }

    private Single<List<Message>> getFactListMessages(Single<TranslateClient> translatedClient,
                                                      MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                      List<TLFactMessageV2> factMessages) {
        return
                translatedClient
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
    }

    protected Single<List<Message>> getTimerListMessages(Single<TranslateClient> translatedClient,
                                                         List<TLTimerMessageV2> timerMessages,
                                                         MPFIntermediateMessageV2 mpfIntermediateMessage
    ) {
        return
                translatedClient
                        .flatMap(translateClient -> Single.just(timerMessages)
                                .flatMapObservable(Observable::fromIterable)
                                .flatMapSingle(timerMessage ->
                                        MessageTimerUtils.validateRecurringTimer(
                                                timerMessage.getRecurInterval(), timerMessage.getRecurIntervalType(),
                                                timerMessage.getRecurIntervalType() != null
                                        ).andThen(Single.defer(() ->
                                                MessageTimerUtils.createTimer(mpfIntermediateMessage,
                                                        Json.encode(timerMessage.getPayload()).get(),
                                                        timerMessage.getMessageType(), timerMessage.getTimerName(),
                                                        timerMessage.getMsUntilExecute(),
                                                        translateClient, disableTranslate,
                                                        this.defaultLogger, timerMessage.getRecurInterval(),
                                                        timerMessage.getRecurIntervalType(),
                                                        timerMessage.getRecurIntervalType() != null)))
                                ).toList());
    }

}
