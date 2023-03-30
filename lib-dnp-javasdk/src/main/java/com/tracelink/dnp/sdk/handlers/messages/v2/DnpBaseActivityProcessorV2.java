/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.v2.response.TLActivityReturnV2;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInSingle;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE;

/**
 * The class for BaseActivityProcessor that has common methods for both rx and non-rx ActivityProcessor
 * Created by itopping 17Dec2021
 */
public abstract class DnpBaseActivityProcessorV2 extends DnpBaseMessageProcessorV2<TLActivityReturnV2> {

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
                .flatMap(message -> wrapMetricInSingle(preProcess(message), preProcessingTimer))
                .flatMap(intMessage -> handleMessageBase(intMessage, intMessage.getDecodedPayload()))
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunctionV2(messageV2.getContextLogger() != null
                        ? messageV2.getContextLogger() : defaultLogger))
                .flatMap(activityReturn -> wrapMetricInSingle(postProcess(messageV2, activityReturn),
                        postProcessingTimer))
                .onErrorResumeNext(err -> MPFErrorHandlingUtil.handleMessageError(messageV2,
                        messageV2.getMessage().getStack(), moduleContext, disableTranslate, err, mpfS3Helper,
                        mpfS3Client));
    }

    protected Single<MPFIntermediateMessageV2> preProcess(MPFIntermediateMessageV2 mpfIntermediateMessage) {
        return generatePresignedUrlsForIncomingMessagePayload(mpfIntermediateMessage)
                .flatMap(updatedPayload -> decodeAndValidatePayload(mpfIntermediateMessage, updatedPayload))
                .map(this::validateAndUpdatePresignedS3MessageFile);
    }

    private Single<List<MPFPayloadBase>> postProcess(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                     TLActivityReturnV2 activityReturn) {
        return updateMessageHeaderInternalFromContext(mpfIntermediateMessage)
                .flatMap(intermediateMessage -> handleSuccessReturn(mpfIntermediateMessage, activityReturn))
                .map(messageOptional -> messageOptional.map(List::of).orElseGet(List::of))
                .flatMap(outgoingMessages -> updateMessagePayloadsForOutgoingMessages(outgoingMessages,
                        mpfIntermediateMessage.getContext()))
                .flatMap(outgoingMessages -> addAllOutgoingOutboundMessages(outgoingMessages, mpfIntermediateMessage))
                .flatMap(messages -> (messages.size() == 2
                        ? saveOutboundMessageToHistory(messages.get(0), messages.get(1),
                        mpfIntermediateMessage.getContextLogger())
                        : Completable.complete())
                        .toSingleDefault(messages))
                .flatMap(this::filterOutMultiRegionMessages);
    }

    protected Single<Optional<Message>> handleSuccessReturn(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                            TLActivityReturnV2 activityReturn) {
        String messageService = mpfIntermediateMessage.getMessage().getStack().size() > 0
                ? MessageUtils.getMessageServiceFromStack(mpfIntermediateMessage.getMessage()) : null;
        boolean isOutboundMessage = (
                mpfIntermediateMessage.getMessage().getMessageType().equals(
                        FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE)
                && mpfIntermediateMessage.getMessage().getMessageService().equals(
                        FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE)
        );
        return (StringUtils.isNotEmpty(messageService) && !isOutboundMessage)
                ? getTranslateClient(mpfIntermediateMessage)
                .flatMap(translateClient -> RequestMessageUtils.validateActivityResponseMessage(
                                activityReturn.getMessageType(),
                                messageService,
                                activityReturn.getResponsePayload())
                        .andThen(Single.defer(() -> RequestMessageUtils.createResponseMessage(
                                mpfIntermediateMessage.getContextLogger(),
                                activityReturn.getMessageType(),
                                messageService,
                                activityReturn.getResponsePayload(),
                                mpfIntermediateMessage.getMessage().getMessageProcessingId(),
                                mpfIntermediateMessage.getMessage().getMessageProcessingStartedTime(),
                                mpfIntermediateMessage.getUpdatedHeader(),
                                disableTranslate ? Optional.empty() : Optional.of(translateClient),
                                mpfIntermediateMessage.getMessage().getStack(),
                                mpfIntermediateMessage.getMessage().createMessageRequestDetailForSelf(),
                                mpfIntermediateMessage.getMessage().determineS3MessageKey(),
                                mpfIntermediateMessage.getMessage().getMessageFlow()
                        ))))
                .map(message -> MultiRegionMessageUtils.setMessageTLRegionsIfNeeded(message,
                        mpfIntermediateMessage.getMessage().getDestinationTLRegion()))
                .map(Optional::of)
                : Single.just(Optional.empty());
    }

    /**
     * Save the outbound request message to the history of the activity response message in its originating region
     *
     * @param outgoingMessage Outgoing multi-region activity response message
     * @param outboundMessage Outbound message wrapping the multi-region activity response
     * @param logger          Context logger
     * @return Completable once the history is updated.
     */
    private Completable saveOutboundMessageToHistory(Message outgoingMessage, Message outboundMessage,
                                                     ContextLogger logger) {
        return mpfS3Helper.getAndDecodeS3File(outgoingMessage.determineS3MessageKey(), mpfS3Client, logger)
                .onErrorReturn(err -> {
                    logger.warn("Failed to get latest s3Details for request message, will use original s3Details.");
                    return outgoingMessage;
                })
                .flatMapCompletable(latestActivityMessage -> RequestMessageUtils.saveMessageToHistory(
                        outgoingMessage.withS3Details(outboundMessage.getS3Details()
                                .withHistory(latestActivityMessage.getS3Details().getHistory())),
                        outboundMessage, mpfS3Helper, mpfS3Client, logger));
    }
}
