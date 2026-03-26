/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.tracing.LocalOTelContextMap;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLNotificationReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils;
import com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessMessageOperationInformation;
import io.opentelemetry.context.Context;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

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
    public Single<List<MPFPayloadBase>> processMessage(MPFIntermediateMessageBase intermediateMessage,
                                                       MPFS3Helper mpfs3Helper) {
        MPFIntermediateMessageV2 messageV2 = (MPFIntermediateMessageV2) intermediateMessage;
        List<MessageStackEntry> originalMessageStack = messageV2.getMessage().getStack().isEmpty()
                ? new ArrayList<>() : new ArrayList<>(messageV2.getMessage().getStack());
        Map<String, Object> originalCallStack =
                getOriginalCallStack(messageV2.getMessage().getContext().getHeaders().getStack());
        AtomicReference<ProcessMessageOperationInformation> operationInfoRef = new AtomicReference<>();
        AtomicReference<TLOperation> operationRef = new AtomicReference<>();
        AtomicReference<String> licensePlateRef = new AtomicReference<>();
        String processingId = com.tracelink.dnp.utils.DnpUtils.uuid();

        return setCallStackToOriginal(messageV2, originalCallStack)
                .flatMap(this::updateHeaders)
                .flatMap(this::populateLogger)
                .flatMap(this::pushMessageToCallStack)
                .flatMap(im -> buildTlContext(getBuilderType(), im))
                .doOnSuccess(message ->
                        handleSpanInitiation(message, processingId, operationInfoRef, operationRef, licensePlateRef)
                )

                .flatMap(message -> wrapMetricInSingle(preProcess(message, mpfs3Helper), preProcessingTimer))
                .flatMap(intMessage -> handleMessageBase(intMessage, intMessage.getDecodedPayload()))
                .flatMap(notificationReturn -> wrapMetricInSingle(postProcess(messageV2, notificationReturn,
                        mpfs3Helper), postProcessingTimer))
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
                                                originalMessageStack,
                                                originalCallStack,
                                                moduleContext,
                                                disableTranslate,
                                                err,
                                                mpfs3Helper)))
                .doOnEvent((res, ex) ->
                        handleSpanCompletion(ex, operationInfoRef, operationRef, licensePlateRef)
                );
    }

    protected Single<MPFIntermediateMessageV2> preProcess(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                          MPFS3Helper mpfs3Helper) {
        return generatePresignedUrlsForIncomingMessagePayload(mpfIntermediateMessage, mpfs3Helper)
                .flatMap(updatedPayload -> decodeAndValidatePayload(mpfIntermediateMessage, updatedPayload))
                .flatMap(message -> validateAndUpdatePresignedS3MessageFile(message, mpfs3Helper));
    }

    private Single<List<MPFPayloadBase>> postProcess(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                     TLNotificationReturnV2 notificationReturn,
                                                     MPFS3Helper mpfs3Helper) {
        return updateMessageHeaderInternalFromContext(mpfIntermediateMessage)
                .flatMap(intermediateMessage -> handleSuccessReturn(mpfIntermediateMessage, notificationReturn))
                .flatMap(outgoingMessages -> updateMessagePayloadsForOutgoingMessages(outgoingMessages,
                        mpfIntermediateMessage.getContext(), mpfs3Helper))
                .flatMap(outgoingMessages -> addAllOutgoingOutboundMessages(outgoingMessages, mpfIntermediateMessage,
                        mpfs3Helper))
                .flatMap(this::filterOutMultiRegionMessages);
    }

    private Single<List<Message>> handleSuccessReturn(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                             TLNotificationReturnV2 notificationReturn) {
        List<TLRequestMessageV2> requestMessages = notificationReturn.getRequestList();
        List<TLFactMessageV2> factMessages = notificationReturn.getFactList();
        List<TLTimerMessageV2> timerMessages = notificationReturn.getTimerList();
        Single<TranslateClient> translatedClient = getTranslateClient(mpfIntermediateMessage);

        Single<List<Message>> startsInternal = getStartsListMessages(translatedClient,
                mpfIntermediateMessage, requestMessages);

        Single<List<Message>> factsInternal = getFactListMessages(translatedClient,
                mpfIntermediateMessage, factMessages);

        Single<List<Message>> timersInternal = MessageTimerUtils.validateAndCreateTimerMessages(translatedClient,
                timerMessages, mpfIntermediateMessage, disableTranslate, mpfIntermediateMessage.getContextLogger(),
                mpfIntermediateMessage.getMessage().getMessageProcessingId());

        return Single.zip(factsInternal, startsInternal, timersInternal,  (facts, starts, timers) -> {
            List<Message> messageInternals = new ArrayList<>();
            messageInternals.addAll(facts);
            messageInternals.addAll(starts);
            messageInternals.addAll(timers);
            return messageInternals;
        })
        .doOnSuccess(this::validateTagFiles)
        .map(outgoingMessages -> MultiRegionMessageUtils.setMessagesTLRegionsIfNeeded(outgoingMessages,
            mpfIntermediateMessage.getMessage().getDestinationTLRegion()));
    }

    private Single<List<Message>> getStartsListMessages(Single<TranslateClient> translatedClient,
                                                        MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                        List<TLRequestMessageV2> requestMessages) {
        return translatedClient
                .flatMap(translateClient -> Single.just(requestMessages)
                        .flatMapObservable(Observable::fromIterable)
                        .flatMapSingle(tlRequestMessage -> RequestMessageUtils.validateRequest(
                                        tlRequestMessage.getMessageType(),
                                        tlRequestMessage.getMessageService(),
                                        tlRequestMessage.getPayload())
                                .andThen(Single.defer(() -> RequestMessageUtils.createRequestMessage(
                                        mpfIntermediateMessage.getContextLogger(),
                                        tlRequestMessage.getMessageType(),
                                        tlRequestMessage.getMessageService(),
                                        tlRequestMessage.getPayload(),
                                        mpfIntermediateMessage.getUpdatedHeader(),
                                        disableTranslate ? Optional.empty() : Optional.of(translateClient),
                                        new ArrayList<>(),
                                        tlRequestMessage.getMessageOptions(),
                                        mpfIntermediateMessage.getMessage().getTransactionObjectId(),
                                        false,
                                        mpfIntermediateMessage.getMessage().getMessageProcessingId()))))
                        .toList());
    }

    private void handleSpanInitiation(MPFIntermediateMessageV2 message,
                                      String processingId,
                                      AtomicReference<ProcessMessageOperationInformation> operationInfoRef,
                                      AtomicReference<TLOperation> operationRef,
                                      AtomicReference<String> licensePlateRef) {
        HeadersInternalRequestHeaderV2 headers = message.getUpdatedHeader();
        // Adding Logger with Headers For testing
        if (headers != null) {
            message.getContextLogger().info("MPF Tracing -> inside handleSpanInitiation:"
                            + "enableTracing: {}, traceparent: {}, tracestate: {}, licensePlate: {}",
                    headers.getEnableTracing(), headers.getTraceparent(),
                    headers.getTracestate(), headers.getLicensePlate());
        } else {
            message.getContextLogger().warn("MPF Tracing -> inside handleSpanInitiation:"
                    + " Headers object is null!");
        }

        boolean tracingEnabled = headers != null && Boolean.TRUE.equals(headers.getEnableTracing());

        if (tracingEnabled) {
            String licensePlate = headers.getLicensePlate();
            licensePlateRef.set(licensePlate);
            ProcessMessageOperationInformation info = buildSpanOperationInfo(message, processingId);
            operationInfoRef.set(info);
            initiateSpan(info, tracingEnabled).onSuccess(operation -> {
                operationRef.set(operation);
                // For recording Tracing span of downstream operations with same LP
                if (licensePlate != null && operation != null) {
                    Context otelContext = Context.current().with(operation.span());
                    LocalOTelContextMap.put(licensePlate, otelContext);
                }
            });
        }
    }

    private void handleSpanCompletion(Throwable ex,
                                      AtomicReference<ProcessMessageOperationInformation> operationInfoRef,
                                      AtomicReference<TLOperation> operationRef,
                                      AtomicReference<String> licensePlateRef) {
        TLOperation operation = operationRef.get();
        if (operation != null) {
            endSpan(operation, operationInfoRef.get(), ex);

            String lp = licensePlateRef.get();
            if (lp != null) {
                LocalOTelContextMap.remove(lp);
            }
        }
    }

    private Single<List<Message>> getFactListMessages(Single<TranslateClient> translatedClient,
                                                      MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                      List<TLFactMessageV2> factMessages) {
        return translatedClient
                .flatMap(translateClient -> Single.just(factMessages)
                        .flatMapObservable(Observable::fromIterable)
                        .flatMapSingle(tlFactMessage -> NotificationMessageUtils.validateFact(
                                        tlFactMessage.getMessageType(),
                                        tlFactMessage.getPayload())
                                .flatMap(ign -> NotificationMessageUtils.createFactMessage(
                                        mpfIntermediateMessage.getContextLogger(),
                                        tlFactMessage.getMessageType(),
                                        tlFactMessage.getPayload(),
                                        mpfIntermediateMessage.getUpdatedHeader(),
                                        disableTranslate ? Optional.empty() : Optional.of(translateClient),
                                        tlFactMessage.getMessageOptions(),
                                        mpfIntermediateMessage.getMessage().getMessageProcessingId())))
                        .toList());
    }

}
