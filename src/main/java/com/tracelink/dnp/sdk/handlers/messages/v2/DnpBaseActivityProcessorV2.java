/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.messages.v2.response.TLActivityReturnV2;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;

import java.util.List;
import java.util.Optional;

/**
 * The class for BaseActivityProcessor that has common methods for both rx and non-rx ActivityProcessor
 * Created by itopping 17Dec2021
 */
public abstract class DnpBaseActivityProcessorV2 extends DnpBaseMessageProcessorV2 {

    protected static final String MESSAGE_HANDLER_TYPE_ACTIVITY_TIMER_TAG_VALUE = "activity";

    protected DnpBaseActivityProcessorV2(DnpMessageProcessorV2Builder builder) {
        super(builder);
    }

    /**
     * Register activity processor
     *
     * @param context                - TLContext
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @return Completable
     */
    @Override
    public Completable register(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable.fromRunnable(() -> messageHandlerRegistry.getActivityHandlers().addActivityHandler(this))
                .andThen(Completable.fromRunnable(() ->
                        messageHandlerRegistry.getActivityHandlers()
                                .addActivityMessageService(messageService, messageType)));
    }

    /**
     * Un-Register activity processor
     *
     * @param context                - TLContext
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @return Completable
     */
    @Override
    public Completable unregister(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable
                .fromRunnable(() -> messageHandlerRegistry.getActivityHandlers().removeActivityHandler(this));
    }

    protected abstract <T extends TLObject> Single<TLActivityReturnV2> handleMessage(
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
                .flatMap(activityReturn -> {
                    Timer.Sample sample = Timer.start();
                    return postProcess(messageV2, activityReturn)
                            .doOnEvent((messageInternals, throwable) -> sample.stop(postProcessingTimer));
                }).map(List::of);
    }

    protected Single<MPFIntermediateMessageV2> preProcess(MPFIntermediateMessageV2 mpfIntermediateMessage) {
        return decodeAndValidatePayload(mpfIntermediateMessage);
    }

    private Single<Message> postProcess(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                        TLActivityReturnV2 activityReturn) {
        return handleSuccessReturn(mpfIntermediateMessage, activityReturn);
    }

    protected Single<Message> handleSuccessReturn(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                  TLActivityReturnV2 activityReturn) {
        Optional<MessageStackEntry> parentMessageOptional =
                MessageUtils.getParentMessageFromStack(mpfIntermediateMessage.getMessage());
        String stackMessageProcessingId = parentMessageOptional.map(MessageStackEntry::getMessageProcessingId)
                .orElseGet(() -> mpfIntermediateMessage.getMessage().getMessageProcessingId());
        long stackMessageProcessingStartedTime =
                parentMessageOptional.map(MessageStackEntry::getMessageProcessingStartedTime)
                        .orElseGet(() -> mpfIntermediateMessage.getMessage().getMessageProcessingStartedTime());
        String messageService = MessageUtils.getMessageServiceFromStack(mpfIntermediateMessage.getMessage());
        return getTranslateClient(mpfIntermediateMessage)
                .flatMap(translateClient -> RequestMessageUtils.validateActivityResponseMessage(
                                activityReturn.getMessageType(),
                                messageService,
                                activityReturn.getResponsePayload())
                        .andThen(Single.defer(() -> RequestMessageUtils.createResponseMessage(
                                this.defaultLogger,
                                activityReturn.getMessageType(),
                                messageService,
                                activityReturn.getResponsePayload(),
                                mpfIntermediateMessage.getMessage().getMessageProcessingId(),
                                stackMessageProcessingId,
                                mpfIntermediateMessage.getMessage().getMessageProcessingStartedTime(),
                                stackMessageProcessingStartedTime,
                                mpfIntermediateMessage.getUpdatedHeader(),
                                disableTranslate ? Optional.empty() : Optional.of(translateClient),
                                mpfIntermediateMessage.getMessage().getStack()
                        ))));
    }

}
