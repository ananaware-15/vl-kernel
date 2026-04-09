/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.tracing.LocalOTelContextMap;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.response.TLActivityReturnV2;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.exceptions.MPFIllegalArgumentException;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.populateRetrialDefaultsIfNeeded;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInSingle;
import static com.tracelink.dnp.sdk.tracing.utils.TracingUtils.formatLog;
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
    public Single<List<MPFPayloadBase>> processMessage(MPFIntermediateMessageBase intermediateMessage,
                                                       MPFS3Helper mpfS3Helper) {
        MPFIntermediateMessageV2 messageV2 = (MPFIntermediateMessageV2) intermediateMessage;
        AtomicReference<TraceMessageOperationInformation> operationInfoRef = new AtomicReference<>();
        AtomicReference<TLOperation> operationRef = new AtomicReference<>();
        AtomicReference<String> licensePlateRef = new AtomicReference<>();
        Map<String, Object> originalCallStack =
                getOriginalCallStack(messageV2.getMessage().getContext().getHeaders().getStack());

        return Single.just(messageV2)
                .flatMap(msg -> setCallStackToOriginal(msg, originalCallStack))
                .flatMap(this::updateHeaders)
                .flatMap(this::populateLogger)
                .flatMap(this::pushMessageToCallStack)
                .flatMap(im -> buildTlContext(getBuilderType(), im))
                .flatMap(message -> wrapMetricInSingle(preProcess(message, mpfS3Helper), preProcessingTimer))
                .doOnSuccess(msg -> handleSpanInitiation(msg, operationInfoRef, operationRef, licensePlateRef))
                .flatMap(intMessage -> handleMessageBase(intMessage, intMessage.getDecodedPayload()))
                .flatMap(activityReturn -> wrapMetricInSingle(postProcess(messageV2, activityReturn, mpfS3Helper),
                        postProcessingTimer))
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunctionV2(this.moduleContext))
                .timeout(getHandlerExecutionTimeout(), TimeUnit.MILLISECONDS, Schedulers.io())
                .onErrorResumeNext(this::formatTimeoutError)
                .onErrorResumeNext(err ->
                        (StringUtils.isNotBlank(messageV2.getMessage().getTransactionObjectId())
                                ? buildTlContext(getBuilderType(), messageV2, S3ClientOwner.TRACELINK_TWF)
                                : Single.just(messageV2))
                                .flatMap(messageWithContext ->
                                        MPFErrorHandlingUtil.handleMessageError(
                                                messageWithContext,
                                                messageV2.getMessage().getStack(),
                                                originalCallStack,
                                                moduleContext,
                                                disableTranslate,
                                                err,
                                                mpfS3Helper)))
                .doOnEvent((res, ex) -> {
                    if (operationRef.get() != null) {
                        endSpan(operationRef.get(), operationInfoRef.get(), ex);
                    }

                    // TODO Rohan uncomment or remove this block
                    /*
                    if (licensePlateRef.get() != null) {
                        LocalOTelContextMap.remove(licensePlateRef.get());
                        ((MPFIntermediateMessageV2) intermediateMessage).getContextLogger()
                                .info(formatLog("DnpBaseMessageProcessorV2", "processMessage",
                                "Removing otel context for processingId: " + licensePlateRef.get()));
                    }
                    */
                });
    }

    protected Single<MPFIntermediateMessageV2> preProcess(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                          MPFS3Helper mpfS3Helper) {
        return generatePresignedUrlsForIncomingMessagePayload(mpfIntermediateMessage, mpfS3Helper)
                .flatMap(updatedPayload -> decodeAndValidatePayload(mpfIntermediateMessage, updatedPayload))
                .flatMap(message -> validateAndUpdatePresignedS3MessageFile(message, mpfS3Helper));
    }

    private Single<List<MPFPayloadBase>> postProcess(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                     TLActivityReturnV2 activityReturn, MPFS3Helper mpfS3Helper) {
        return updateMessageHeaderInternalFromContext(mpfIntermediateMessage)
                .flatMapMaybe(intermediateMessage -> handleSuccessReturn(mpfIntermediateMessage, activityReturn))
                .flatMapSingleElement(outgoingMessages -> updateMessagePayloadForOutgoingMessage(outgoingMessages,
                        mpfIntermediateMessage.getContext(), mpfS3Helper))
                .flatMapSingleElement(message -> MultiRegionMessageUtils.isOutgoingMessageMultiRegion(message)
                        ? createOutboundActivityResponse(mpfIntermediateMessage, message, mpfS3Helper)
                        : Single.just(message))
                .map(message -> List.of((MPFPayloadBase) message))
                .switchIfEmpty(Single.just(List.of()))
                .map(list -> {
                    mpfIntermediateMessage.setMessageState(MPFMessageState.COMPLETED);
                    return list;
                });
    }

    protected Maybe<Message> handleSuccessReturn(MPFIntermediateMessageV2 mpfIntermediateMessage,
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
                                Optional.ofNullable(activityReturn.getMessageOptions())
                                        .map(MessageOptions::getPartitionGroupConfiguration)
                                        .orElse(null),
                                disableTranslate ? Optional.empty() : Optional.of(translateClient),
                                mpfIntermediateMessage.getMessage().getStack(),
                                mpfIntermediateMessage.getMessage().createMessageRequestDetailForSelf(),
                                MessageKeyUtils.determineS3MessageKey(mpfIntermediateMessage.getMessage()),
                                mpfIntermediateMessage.getMessage().getTransactionObjectId(),
                                populateRetrialDefaultsIfNeeded(activityReturn.getMessageOptions())
                                        .getRetrialConfiguration(),
                                mpfIntermediateMessage.getMessage().getParentProcessingId(),
                                Optional.ofNullable(activityReturn.getMessageOptions())
                                        .map(MessageOptions::getMpfS3TagFile).orElse(null)
                        ))))
                .doOnSuccess(this::validateTagFile)
                .map(message -> MultiRegionMessageUtils.setMessageTLRegionsIfNeeded(message,
                        mpfIntermediateMessage.getMessage().getDestinationTLRegion()))
                .toMaybe()
                : Maybe.empty();
    }

    private void validateTagFile(Message message) throws MPFIllegalArgumentException {
        validateTagFiles(List.of(message));
    }

    /**
     * Create the outbound request message and save it to the history of the activity response message
     *
     * @param mpfIntermediateMessage intermediate processed message
     * @param outgoingMessage        Outgoing multi-region activity response message
     * @param mpfS3Helper            Helper for s3 ops
     * @return Single of outbound message
     */
    private Single<Message> createOutboundActivityResponse(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                           Message outgoingMessage, MPFS3Helper mpfS3Helper) {
        return getActivityUpdatedWithLatestHistory(outgoingMessage, mpfIntermediateMessage.getContextLogger(),
                mpfS3Helper)
                .flatMap(updatedOutgoingMessage -> getTranslateClient(mpfIntermediateMessage)
                        .flatMap(translateClient ->
                                MultiRegionMessageUtils.createOutboundMessage(updatedOutgoingMessage, moduleContext,
                                        mpfIntermediateMessage.getContextLogger(), Optional.ofNullable(translateClient),
                                        mpfS3Helper,
                                        ModuleCollection.getItem(moduleContext, MetricRegistry.class)))
                        .flatMap(outboundMessage -> RequestMessageUtils.saveMessageToHistory(updatedOutgoingMessage,
                                        outboundMessage, mpfS3Helper, mpfIntermediateMessage.getContextLogger())
                                .toSingleDefault(outboundMessage)));
    }

    /**
     * Get the latest history of the activity message from s3 to preserve on future writes.
     *
     * @param message       activity message
     * @param logger        context logger
     * @param mpfS3Helper   Helper for s3 ops
     * @return Updated activity message
     */
    private Single<Message> getActivityUpdatedWithLatestHistory(Message message, ContextLogger logger,
                                                                MPFS3Helper mpfS3Helper) {
        return mpfS3Helper.getAndDecodeS3File(MessageKeyUtils.determineS3MessageKey(message), logger)
                .onErrorReturn(err -> {
                    logger.warn("Failed to get latest s3Details for request message, will use original s3Details.");
                    return message;
                })
                .map(latestActivityMessage -> message.withS3Details(message.getS3Details()
                        .withHistory(latestActivityMessage.getS3Details().getHistory())));
    }
}
