/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageRequestDetail;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.MessageHistoryEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.MessageS3Detail;
import com.tracelink.dnp.adminutils.mpf.message.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.childlist.MessageChildResponseDetails;
import com.tracelink.dnp.adminutils.mpf.message.s3details.childlist.MessageErrorDetails;
import com.tracelink.dnp.adminutils.tracing.LocalOTelContextMap;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.messages.v2.payload.MPFMessage;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv5.MessageServiceManagerTimerMessagePayloadV5;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.exceptions.MPFIllegalArgumentException;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.tracelink.dnp.api.context.messages.MPFMessageClass.ACTIVITY_RESPONSE;
import static com.tracelink.dnp.api.context.messages.MPFMessageClass.ERROR_RESPONSE;
import static com.tracelink.dnp.api.context.messages.MPFMessageClass.FACT;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.TIMER_MESSAGE_PAYLOAD_SCHEMA;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getLatestMessageStackEntry;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getParentProcessingId;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.populateRetrialDefaultsIfNeeded;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInSingle;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.getDestinationTLRegion;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.setMessagesTLRegionsIfNeeded;
import static com.tracelink.dnp.sdk.tracing.utils.TracingUtils.formatLog;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TRANSACTION_WORKFLOW_PAUSE_TYPE;

/**
 * The class for BaseDeciderProcessor that has common methods for both rx and non-rx DeciderProcessor
 * Created by itopping 17Dec2021
 */
public abstract class DnpBaseDeciderProcessorV2 extends DnpBaseMessageProcessorV2<TLDeciderReturnV2> {

    protected static final String MESSAGE_HANDLER_TYPE_DECIDER_TIMER_TAG_VALUE = "decider";
    protected final boolean isDefaultHandler;

    protected DnpBaseDeciderProcessorV2(DnpMessageProcessorV2Builder builder) {
        super(builder);
        isDefaultHandler = builder.isDefaultHandler();
    }

    /**
     * Register decider processor
     *
     * @param context                - TLContext
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @return Completable
     */
    @Override
    public Completable register(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable.fromRunnable(() -> messageHandlerRegistry.getDeciderHandlers().addDeciderHandler(this))
                .andThen(Completable.fromRunnable(() ->
                        messageHandlerRegistry.getDeciderHandlers()
                                .addDeciderMessageService(messageService, messageType)
                ));
    }

    /**
     * Un-Register decider processor
     *
     * @param context                - TLContext
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @return Completable
     */
    @Override
    public Completable unregister(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        if (isDefaultHandler && !TLMessagePipelineManager.isPodShuttingDown()) {
            return Completable.fromAction(() ->
                    defaultLogger.info("Skipped unregistering of default runtime message handler: {}", getName()));
        }
        return Completable.fromRunnable(() -> messageHandlerRegistry.getDeciderHandlers().removeDeciderHandler(this));
    }

    @Override
    public String getFQN() {
        return isDefaultHandler || disableRouting() ? getName() : getPrefix() + getName();
    }

    protected abstract <T extends TLObject> Single<TLDeciderReturnV2> handleMessage(
            MPFIntermediateMessageV2 intermediateMessage, T payload);

    @Override
    public Single<List<MPFPayloadBase>> processMessage(MPFIntermediateMessageBase intermediateMessage,
                                                       MPFS3Helper mpfS3Helper) {
        MPFIntermediateMessageV2 messageV2 = (MPFIntermediateMessageV2) intermediateMessage;
        AtomicReference<TraceMessageOperationInformation> operationInfoRef = new AtomicReference<>();
        AtomicReference<TLOperation> operationRef = new AtomicReference<>();
        AtomicReference<String> licensePlateRef = new AtomicReference<>();
        List<MessageStackEntry> originalMessageStack = new ArrayList<>(messageV2.getMessage().getStack());
        Map<String, Object> originalCallStack =
                getOriginalCallStack(messageV2.getMessage().getContext().getHeaders().getStack());
        return Single.just(messageV2)
                .flatMap(msg ->
                        setStacksToOriginalAndContextVariablesToEmptyMap(msg, originalMessageStack, originalCallStack))
                .flatMap(this::updateHeaders)
                .flatMap(this::populateLogger)
                .flatMap(this::pushMessageToCallStack)
                .flatMap(im -> buildTlContext(getBuilderType(), im))
                .flatMap(message -> wrapMetricInSingle(preProcess(message, mpfS3Helper), preProcessingTimer))
                .doOnSuccess(msg -> handleSpanInitiation(msg, operationInfoRef, operationRef, licensePlateRef))
                .flatMap(intMessage -> handleMessageBase(intMessage, intMessage.getDecodedPayload()))
                .map(this::defaultActionType)
                .flatMap(deciderMessageReturn -> wrapMetricInSingle(postProcess(messageV2, deciderMessageReturn,
                                mpfS3Helper), postProcessingTimer))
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
                                                mpfS3Helper)))
                .doOnEvent((res, ex) -> {
                    if (operationRef.get() != null) {
                        endSpan(operationRef.get(), operationInfoRef.get(), ex);
                    }
                    // TODO Rohan uncomment or remove this block
                    /*
                    if (licensePlateRef.get() != null) {
                        LocalOTelContextMap.remove(licensePlateRef.get());
                        messageV2.getContextLogger()
                                .info(formatLog("BaseDeciderProcessor", "processMessage",
                                "Removing otel context for processingId: " + licensePlateRef.get()));
                    }
                    */
                });
    }

    /**
     * Ensure the message stack and call stack are restored to their original value when starting the chain. This is
     * needed because the stacks can be modified and in-pod retry attempts will have the modified stack for each retry
     * attempt.
     *
     * @param messageV2             Intermediate message
     * @param originalMessageStack  Original Message Stack
     * @param originalCallStack     Original Call Stack
     * @return Single of intermediate message
     */
    protected static Single<MPFIntermediateMessageV2> setStacksToOriginalAndContextVariablesToEmptyMap(
            MPFIntermediateMessageV2 messageV2, List<MessageStackEntry> originalMessageStack,
            Map<String, Object> originalCallStack) {
        return Single.fromCallable(() -> {
            messageV2.getMessage().setStack(new ArrayList<>(originalMessageStack));
            messageV2.getMessage().setContextVariables(new HashMap<>());
            return messageV2;
        }).flatMap(message -> setCallStackToOriginal(message, originalCallStack));
    }

    protected Single<MPFIntermediateMessageV2> preProcess(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                          MPFS3Helper mpfS3Helper) {
        mpfIntermediateMessage.getContextLogger().debug(() ->
                "[INSIDE DECIDER PROCESSOR] messageProcessingId: "
                        + mpfIntermediateMessage.getMessage().getMessageProcessingId() + " s3ObjectId: "
                        + MessageKeyUtils.determineS3MessageKey(mpfIntermediateMessage.getMessage()));
        return generatePresignedUrlsForIncomingMessagePayload(mpfIntermediateMessage, mpfS3Helper)
                .flatMap(updatedPayload -> decodeAndValidatePayload(mpfIntermediateMessage, updatedPayload))
                .flatMap(payload -> {
                    if (RequestMessageUtils.isResponseOrErrorMessageClass(payload.getMessage().getMessageClass())) {
                        if (CollectionUtils.isEmpty(payload.getMessage().getStack())) {
                            return Single.error(new IllegalStateException("Message stack is empty for response message"
                                    + " with id " + payload.getMessage().getMessageProcessingId()
                                    + ", something must have gone wrong."));
                        } else {
                            MessageStackEntry parentMessageStackEntry =
                                    getLatestMessageStackEntry(mpfIntermediateMessage.getMessage());
                            return mpfS3Helper.getAndDecodeS3File(parentMessageStackEntry, true,
                                            mpfIntermediateMessage.getContextLogger())
                                    .flatMap(latestParentS3 -> updateContextVariablesAndProcessNetworkId(
                                            mpfIntermediateMessage, latestParentS3, parentMessageStackEntry,
                                            mpfS3Helper)
                                            .flatMap(updatedIntermediateMessage -> updateHistoryForParentMessage(
                                                    updatedIntermediateMessage, latestParentS3, mpfS3Helper)));
                        }
                    } else {
                        return Single.just(payload);
                    }
                });
    }

    protected Single<List<MPFPayloadBase>> postProcess(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                       TLDeciderReturnV2 deciderReturn, MPFS3Helper mpfs3Helper) {
        return validateDeciderReturn(deciderReturn)
                .andThen(Single.defer(() -> updateMessageHeaderInternalFromContext(mpfIntermediateMessage))
                        .flatMap(intermediateMessage -> handleSuccessReturn(intermediateMessage, deciderReturn,
                                mpfs3Helper))
                        .doOnSuccess(ign -> {
                            // If duplicate is being ignored, then message state shouldn't be updated.
                            // Otherwise, if the messageStateToUpdate wasn't set before means that the message is a
                            // response for top level decider that is completed.
                            if (deciderReturn.getActionType().equals(TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE)) {
                                mpfIntermediateMessage.setMessageState(null);
                            } else if (Objects.isNull(
                                    mpfIntermediateMessage.getMessageStateHolder().getMessageState())) {
                                mpfIntermediateMessage.setMessageState(MPFMessageState.COMPLETED);
                            }
                        }))
                .doOnError(err -> mpfIntermediateMessage.getContextLogger().error("Post-processing failed for "
                        + "message with key " + mpfIntermediateMessage.getMessage().getS3MessageKey(), err));
    }

    /**
     * If actionType in given decider return is null, default to send_request.
     *
     * @param deciderReturnV2 Decider return from the message handler.
     * @return Decider return from message handler with actionType defaulted if previously null
     */
    protected TLDeciderReturnV2 defaultActionType(TLDeciderReturnV2 deciderReturnV2) {
        if (Objects.isNull(deciderReturnV2.getActionType())) {
            deciderReturnV2.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        }
        return deciderReturnV2;
    }

    /**
     * Validate the fields set on the decider return.
     *
     * @param deciderReturnV2 Decider return to validate.
     * @return Completable
     */
    protected Completable validateDeciderReturn(TLDeciderReturnV2 deciderReturnV2) {
        Completable response = Completable.complete();
        List<TLTimerMessageV2> timerRequests = deciderReturnV2.getTimerList().stream().filter(timerMessageV2 ->
                StringUtils.isNotEmpty(timerMessageV2.getMessageService())).collect(Collectors.toList());
        if (deciderReturnV2.getActionType() == TLDeciderReturnV2.ActionType.DECIDER_RESPONSE
                && deciderReturnV2.getContextVariables() != null && !deciderReturnV2.getContextVariables().isEmpty()) {
            response = Completable.error(new
                    MPFIllegalArgumentException("Context variables on decider response cannot be non-empty."));
        } else if (timerRequests.stream().anyMatch(timerMessageV2 -> timerMessageV2.getRecurIntervalType() != null)) {
            response = Completable.error(new MPFBadRequestException("Cannot send a recurring timer request message."));
        }
        return response;
    }

    private Single<List<MPFPayloadBase>> handleSuccessReturn(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                             TLDeciderReturnV2 deciderReturn,
                                                             MPFS3Helper mpfs3Helper) {

        List<MessageStackEntry> stack = mpfIntermediateMessage.getMessage().getStack();
        String messageProcessingId = mpfIntermediateMessage.getMessage().getMessageProcessingId();
        long messageProcessingStartedTime = mpfIntermediateMessage.getMessage().getMessageProcessingStartedTime();
        String s3MessageKey = MessageKeyUtils.determineS3MessageKey(mpfIntermediateMessage.getMessage());
        // If receiving a response, the latest stack entry is the message to update for response or childlist.
        if (RequestMessageUtils.isResponseOrErrorMessageClass(mpfIntermediateMessage.getMessage().getMessageClass())) {
            MessageStackEntry requestMessage = stack.get(stack.size() - 1);
            messageProcessingId = requestMessage.getMessageProcessingId();
            messageProcessingStartedTime = requestMessage.getMessageProcessingStartedTime();
            s3MessageKey = MessageKeyUtils.determineS3MessageKey(requestMessage);

            // Only remove the stack entry if also sending a response message at this time.
            if (deciderReturn.getActionType() == TLDeciderReturnV2.ActionType.DECIDER_RESPONSE) {
                stack.remove(stack.size() - 1);
                MessageUtils.updateContextualOwnerForResponseMessage(mpfIntermediateMessage);
                MessageUtils.updateAuthzTokenForResponseMessage(mpfIntermediateMessage);
            }
        }
        Single<TranslateClient> translatedClient = getTranslateClient(mpfIntermediateMessage);

        Single<List<Message>> factList = getFactListMessages(translatedClient, mpfIntermediateMessage,
                deciderReturn, messageProcessingId);

        List<TLTimerMessageV2> timerMessages = deciderReturn.getTimerList();
        long numTimerRequests = timerMessages.stream().filter(tlTimerMessageV2 ->
                StringUtils.isNotEmpty(tlTimerMessageV2.getMessageService())
                        && !tlTimerMessageV2.isSendNoResponse()).count();
        timerMessages.stream()
                .filter(tlTimerMessageV2 -> StringUtils.isNotBlank(tlTimerMessageV2.getMessageService())
                        && !tlTimerMessageV2.isSendNoResponse())
                .forEach(tlTimerMessageV2 -> updatePartitionGroupConfigForOutgoingRequest(mpfIntermediateMessage,
                        tlTimerMessageV2.getMessageOptions()));

        Single<List<Message>> requestMessages = getRequestListMessages(translatedClient, mpfIntermediateMessage,
                deciderReturn, messageProcessingId, messageProcessingStartedTime, s3MessageKey,
                numTimerRequests);

        Single<List<Message>> timersInternal = MessageTimerUtils.validateAndCreateTimerMessages(translatedClient,
                timerMessages, mpfIntermediateMessage, disableTranslate, mpfIntermediateMessage.getContextLogger(),
                messageProcessingId);

        String finalS3MessageKey = s3MessageKey;
        return Single.zip(factList, requestMessages, timersInternal,
                (facts, requests, timers) -> {
                    List<Message> messageList = new ArrayList<>(facts);
                    messageList.addAll(requests);
                    messageList.addAll(timers);
                    return messageList;
                })
                .doOnSuccess(this::validateTagFiles)
                .flatMap(outgoingMessages -> updateMessagePayloadsForOutgoingMessages(
                        outgoingMessages, mpfIntermediateMessage.getContext(), mpfs3Helper))
                .map(outgoingMessages -> setMessagesTLRegionsIfNeeded(outgoingMessages,
                        mpfIntermediateMessage.getMessage().getDestinationTLRegion()))
                .flatMap(messages -> updateS3FileForOutgoingRequests(
                        finalS3MessageKey, mpfIntermediateMessage, messages,
                        deciderReturn, numTimerRequests > 0, mpfs3Helper)
                        .toSingleDefault(messages))
                        .flatMap(this::filterOutMultiRegionMessages);

    }

    private Single<List<Message>> getFactListMessages(Single<TranslateClient> translatedClient,
                                                      MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                      TLDeciderReturnV2 deciderReturn, String parentProcessingId) {
        return translatedClient
                .flatMap(translateClient -> Single.just(deciderReturn.getFactList())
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
                                        parentProcessingId
                                ))).toList());
    }

    private Single<List<Message>> getRequestListMessages(Single<TranslateClient> translatedClient,
                                                         MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                         TLDeciderReturnV2 deciderReturn,
                                                         String messageProcessingId,
                                                         long messageProcessingStartedTime,
                                                         String s3MessageKey,
                                                         long numTimerRequests) {
        return Single.fromCallable(() -> CollectionUtils.isEmpty(mpfIntermediateMessage.getMessage().getStack()))
                .flatMap(isStackEmpty -> validateRequestList(deciderReturn.getRequestList(), numTimerRequests,
                        deciderReturn.getActionType(), mpfIntermediateMessage, isStackEmpty)
                        .andThen(Single.defer(() -> translatedClient
                                .flatMap(translateClient ->
                                        validateAndGetRequestListMessages(mpfIntermediateMessage, deciderReturn,
                                                shouldDeciderResponseBeSent(mpfIntermediateMessage.getContextLogger(),
                                                        deciderReturn, isStackEmpty),
                                                messageProcessingId, messageProcessingStartedTime, s3MessageKey,
                                                translateClient, deciderReturn.getRequestList()
                                        ))
                        )));
    }

    /**
     * Validate the messages included in the response's requestList.
     *
     * @param mpfIntermediateMessage       -Int. message being processed.
     * @param deciderReturn                -Decider return object
     * @param shouldCoupledMessageBeSent   -True if the coupled request/response message should be published, else false
     * @param messageProcessingId          -Message processing ID to use for a response message or as parent processing
     *                                      ID for a request message
     * @param messageProcessingStartedTime -Message processing started time to use for a response message
     * @param s3MessageKey                 -S3 message key to use for a response message
     * @param translateClient              -Translate client
     * @param tlRequestMessages            -List of Request Messages
     * @return Single List of Message(s) to be published
     */
    private Single<List<Message>> validateAndGetRequestListMessages(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                                    TLDeciderReturnV2 deciderReturn,
                                                                    boolean shouldCoupledMessageBeSent,
                                                                    String messageProcessingId,
                                                                    long messageProcessingStartedTime,
                                                                    String s3MessageKey,
                                                                    TranslateClient translateClient,
                                                                    List<TLRequestMessageV2> tlRequestMessages) {
        return Observable.fromIterable(tlRequestMessages)
                .filter(tlRequestMessage -> shouldCoupledMessageBeSent || tlRequestMessage.isSendNoResponse())
                .flatMapSingle(tlRequestMessage -> {
                    if (deciderReturn.getActionType() == TLDeciderReturnV2.ActionType.DECIDER_RESPONSE
                            && !tlRequestMessage.isSendNoResponse()) {
                        return RequestMessageUtils.validateAndSetDeciderResponseFields(
                                mpfIntermediateMessage.getContextLogger(), tlRequestMessage,
                                        MessageUtils.getMessageServiceFromStack(mpfIntermediateMessage.getMessage()))
                                .andThen(Single.defer(() -> createOutgoingDeciderResponseMessage(mpfIntermediateMessage,
                                        tlRequestMessage, messageProcessingId, messageProcessingStartedTime,
                                        s3MessageKey, translateClient)))
                                .map(responseMessage -> {
                                    mpfIntermediateMessage.setMessageState(MPFMessageState.COMPLETED);
                                    return responseMessage;
                                });
                    } else {
                        return RequestMessageUtils
                                .validateRequest(tlRequestMessage.getMessageType(),
                                        tlRequestMessage.getMessageService(), tlRequestMessage.getPayload())
                                .andThen(Single.defer(() -> {
                                    if (tlRequestMessage.isSendNoResponse()) {
                                        return Single.just(Collections.<MessageStackEntry>emptyList());
                                    } else {
                                        return RequestMessageUtils
                                                .getUpdatedStackForRequestMessage(mpfIntermediateMessage);
                                    }
                                }))
                                .flatMap(updatedStack -> getOutgoingRequestMessage(mpfIntermediateMessage,
                                        tlRequestMessage,
                                        translateClient,
                                        updatedStack,
                                        messageProcessingId))
                                .flatMap(requestMessage -> RequestMessageUtils
                                        .validateRequestMessageStackOriginatingTLRegion(requestMessage)
                                        .toSingleDefault(requestMessage))
                                .map(message -> {
                                    if (!message.isSendNoResponse()) {
                                        mpfIntermediateMessage.setMessageStateToAwaitResponse(
                                                message.getMessageService(),
                                                message.getMessageProcessingStartedTime());
                                    }
                                    return message;
                                });
                    }
                }).toList();
    }

    /**
     * Validate the given request list depending on whether a timer request was also specified.
     *
     * @param requestList      Request list to validate.
     * @param numTimerRequests Number of timer requests being sent.
     * @param processedMessage Intermediate incoming message that has been processed to return the given requestList.
     * @param isStackEmpty     Is the message stack empty?
     * @return Completable
     */
    protected static Completable validateRequestList(
            List<TLRequestMessageV2> requestList, long numTimerRequests, TLDeciderReturnV2.ActionType actionType,
            MPFIntermediateMessageV2 processedMessage, boolean isStackEmpty) {
        List<TLRequestMessageV2> nonDecoupledRequests = Objects.isNull(requestList)
                ? Collections.emptyList()
                : requestList.stream()
                .filter(request -> !request.isSendNoResponse())
                .collect(Collectors.toList());

        int requestListSize = nonDecoupledRequests.size();
        long numCoupledRequests = requestListSize + numTimerRequests;
        ContextLogger logger = processedMessage.getContextLogger();
        if (actionType == TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE) {
            if (numCoupledRequests > 0) {
                return Completable.error(new RetryableException(String.format("Decider returned %s action type "
                                + "but specified a coupled request/response message in the %s list",
                        TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE, requestListSize > 0 ? "request" : "timer")));
            } else {
                return Completable.fromAction(() -> logger.warn("{} message with key {} is suspected to be a "
                                + "duplicate and will skip sending out any coupled request/response messages.",
                        processedMessage.getMessage().getMessageClass(),
                        processedMessage.getMessage().getS3MessageKey()));
            }
        } else if (numCoupledRequests > 1) {
            return Completable.error(new MPFBadRequestException("Scatter/Gather not implemented yet, number "
                    + "of requests between request and timer list on decider response cannot be more than one."));
        } else if (numTimerRequests > 0 && actionType == TLDeciderReturnV2.ActionType.DECIDER_RESPONSE) {
            return Completable.error(new MPFBadRequestException("Cannot send a timer response message."));
        } else if (requestListSize == 1 || isStackEmpty) {
            //Short circuit on some of the other validations if they don't need to be performed.
            return Completable.complete();
        } else if (requestListSize == 0) {
            if (numTimerRequests == 1) {
                logger.warn("requestList on decider response is empty, but a timer request exists");
                return Completable.complete();
            } else {
                return Completable.error(new MPFBadRequestException("requestList on decider response cannot be empty"));
            }
        } else {
            return Completable.complete();
        }
    }

    /**
     * Check if a message flow is being paused. This needs to allow the request list to skip validation and not send a
     * response.
     *
     * @param outgoingRequest DeciderResponse in MPF.
     * @return true if the parameters line up to a transaction workflow being paused
     */
    private static boolean isPausedWorkflow(TLDeciderReturnV2 outgoingRequest) {
        return StringUtils.equals(TRANSACTION_WORKFLOW_PAUSE_TYPE, outgoingRequest.getRequestList().isEmpty()
                ? "" : outgoingRequest.getRequestList().get(0).getMessageType());
    }

    /**
     * Determines whether or not a decider response must be sent.
     *
     * @param contextLogger -ContextLogger
     * @param deciderReturn -Decider return object
     * @param isStackEmpty  -Indicates whether or not message stack is empty
     * @return boolean, with true indicating a response should be sent
     */
    protected boolean shouldDeciderResponseBeSent(ContextLogger contextLogger, TLDeciderReturnV2 deciderReturn,
                                                  boolean isStackEmpty) {
        boolean sendResponse = false;
        if (deciderReturn.getActionType() != TLDeciderReturnV2.ActionType.DECIDER_RESPONSE
                && CollectionUtils.isNotEmpty(deciderReturn.getRequestList())) {
            contextLogger.debug(() -> "Not decider response. Will send request messages");
            sendResponse = true;
        } else if (deciderReturn.getActionType() == TLDeciderReturnV2.ActionType.DECIDER_RESPONSE && !isStackEmpty
                && !isPausedWorkflow(deciderReturn)) {
            contextLogger.debug(() -> "Stack is not empty. Will send decider response message");
            sendResponse = true;
        }
        return sendResponse;
    }

    /**
     * Creates the outgoing Response message.
     *
     * @param mpfIntermediateMessage       Decider message for which the request/response is being sent.
     * @param tlRequestMessage             Message to send from decider response.
     * @param messageProcessingId          Message processing id for response message.
     * @param messageProcessingStartedTime Message processing start time for response message.
     * @param s3MessageKey                 S3 message key for response message.
     * @param translateClient              Translate client.
     * @return Message object created for the outgoing request/response message.
     */
    protected Single<Message> createOutgoingDeciderResponseMessage(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                                   TLRequestMessageV2 tlRequestMessage,
                                                                   String messageProcessingId,
                                                                   long messageProcessingStartedTime,
                                                                   String s3MessageKey,
                                                                   TranslateClient translateClient) {
        Message processedMessage = mpfIntermediateMessage.getMessage();
        List<MessageStackEntry> stack = processedMessage.getStack();
        mpfIntermediateMessage.getContextLogger().debug(() -> "Getting outgoing RESPONSE with messageType "
                + tlRequestMessage.getMessageType() + " and messageService " + tlRequestMessage.getMessageService());
        return getOutgoingResponseMessage(mpfIntermediateMessage, tlRequestMessage,
                messageProcessingId, messageProcessingStartedTime, s3MessageKey, translateClient, stack);
    }

    /**
     * Get outgoing message for sending a response.
     *
     * @param mpfIntermediateMessage       Intermediate Message
     * @param tlRequestMessage             Request Message
     * @param messageProcessingId          Message Processing ID
     * @param messageProcessingStartedTime Time message processing started
     * @param translateClient              Translate Client
     * @param stack                        Stack
     * @param s3MessageKey                 S3 message key for response message.
     * @return Single of Message object
     */
    private Single<Message> getOutgoingResponseMessage(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                       TLRequestMessageV2 tlRequestMessage,
                                                       String messageProcessingId,
                                                       long messageProcessingStartedTime,
                                                       String s3MessageKey,
                                                       TranslateClient translateClient,
                                                       List<MessageStackEntry> stack) {
        return RequestMessageUtils.createResponseMessage(
                mpfIntermediateMessage.getContextLogger(),
                        tlRequestMessage.getMessageType(),
                        tlRequestMessage.getMessageService(),
                        tlRequestMessage.getPayload(),
                        messageProcessingId,
                        messageProcessingStartedTime,
                        mpfIntermediateMessage.getUpdatedHeader(),
                        tlRequestMessage.getMessageOptions().getPartitionGroupConfiguration(),
                        disableTranslate ? Optional.empty() : Optional.of(translateClient),
                        stack,
                        determineRequestDetails(mpfIntermediateMessage),
                        s3MessageKey,
                        mpfIntermediateMessage.getMessage().getTransactionObjectId(),
                        populateRetrialDefaultsIfNeeded(tlRequestMessage.getMessageOptions()).getRetrialConfiguration(),
                        getParentProcessingId(stack)
                                .orElse(mpfIntermediateMessage.getMessage().getParentProcessingId()),
                        Optional.ofNullable(tlRequestMessage.getMessageOptions())
                                .map(MessageOptions::getMpfS3TagFile).orElse(null))
                .doOnSuccess(responseMessage -> {
                    String givenDestinationRegion = getDestinationTLRegion(tlRequestMessage.getMessageOptions())
                            .orElse(null);
                    if (StringUtils.isNotBlank(givenDestinationRegion)
                            && !givenDestinationRegion.equals(responseMessage.getDestinationTLRegion())) {
                        mpfIntermediateMessage.getContextLogger().warn("Destination region {} was specified on the"
                                + " response payload. This value will be ignored and the originating region of the"
                                + " caller, {}, will be used",
                                givenDestinationRegion, responseMessage.getDestinationTLRegion());
                    }
                });
    }

    /**
     * Determines the request details for the decider response message.
     * If processing a response message only partitionGroupConfiguration will be populated initially.
     * The rest of the request details will be filled in by
     * {@link #updateS3DetailsForParentAndMatchingResponse(Message, List, MPFIntermediateMessageV2)}.
     *
     * @param mpfIntermediateMessage The intermediate message containing message request detail if processing response
     * @return A Single containing the MessageRequestDetail without adjusted request total message size.
     */
    private MessageRequestDetail determineRequestDetails(MPFIntermediateMessageV2 mpfIntermediateMessage) {

        return mpfIntermediateMessage.getParentPartitionGroupConfiguration()
                .map(partitionGroupConfiguration ->
                        new MessageRequestDetail().withRequestPartitionGroupConfiguration(partitionGroupConfiguration))
                .orElse(mpfIntermediateMessage.getMessage().createMessageRequestDetailForSelf());
    }

    /**
     * Get outgoing message for sending a request.
     *
     * @param mpfIntermediateMessage Intermediate Message
     * @param tlRequestMessage       Request Message
     * @param translateClient        Translate client
     * @param stack                  Stack
     * @param parentProcessingId     Parent processing ID
     * @return Single of Message
     */
    protected Single<Message> getOutgoingRequestMessage(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                        TLRequestMessageV2 tlRequestMessage,
                                                        TranslateClient translateClient,
                                                        List<MessageStackEntry> stack,
                                                        String parentProcessingId) {
        int currentRetryCount = mpfIntermediateMessage.getMessage().getMessageClass() == ERROR_RESPONSE
                ? mpfIntermediateMessage.getMessage().getCurrentRetryCount() : 0;
        return RequestMessageUtils.createRequestMessage(mpfIntermediateMessage.getContextLogger(),
                        tlRequestMessage.getMessageType(), tlRequestMessage.getMessageService(),
                        tlRequestMessage.getPayload(),
                        mpfIntermediateMessage.getUpdatedHeader(),
                        disableTranslate
                                ? Optional.empty()
                                : Optional.of(translateClient),
                        stack,
                        updatePartitionGroupConfigForOutgoingRequest(mpfIntermediateMessage,
                                tlRequestMessage.getMessageOptions()),
                        mpfIntermediateMessage.getMessage().getTransactionObjectId(),
                        tlRequestMessage.isSendNoResponse(),
                        parentProcessingId)
                .map(message -> message.withCurrentRetryCount(currentRetryCount));
    }

    /**
     * Defaults response partition group and key for an outgoing request based on the parent message's config.
     *
     * @param mpfIntermediateMessage The incoming intermediate message with the parent partition group configuration.
     * @param requestMessageOptions  The message options of the outgoing request.
     * @return The request message options with the updated partition group configuration.
     */
    private MessageOptions updatePartitionGroupConfigForOutgoingRequest(
            MPFIntermediateMessageV2 mpfIntermediateMessage, MessageOptions requestMessageOptions) {
        PartitionGroupConfiguration parentPartitionGroupConfig = mpfIntermediateMessage
                .getParentPartitionGroupConfiguration()
                .or(() -> Optional.ofNullable(mpfIntermediateMessage.getMessage().getPartitionGroupConfiguration()))
                .orElse(new PartitionGroupConfiguration());
        MessageOptions messageOptions = Optional.ofNullable(requestMessageOptions).orElse(new MessageOptions());
        PartitionGroupConfiguration partitionGroupConfiguration =
                Optional.ofNullable(messageOptions.getPartitionGroupConfiguration())
                        .orElse(new PartitionGroupConfiguration());
        if (Objects.isNull(partitionGroupConfiguration.getResponsePartitionGroupName())
                && Objects.isNull(partitionGroupConfiguration.getResponsePartitionKey())) {
            partitionGroupConfiguration.setResponsePartitionGroupName(
                    parentPartitionGroupConfig.getPartitionGroupName());
            partitionGroupConfiguration.setResponsePartitionKey(
                    parentPartitionGroupConfig.getPartitionKey());
        }
        return messageOptions.withPartitionGroupConfiguration(partitionGroupConfiguration);
    }

    protected <T extends TLObject> MPFMessage<T> getDeciderMessageWrapper(MPFIntermediateMessageV2 intermediateMessage,
                                                                          T payload) {
        return intermediateMessage.getMessage().getMessageClass() == MPFMessageClass.COMPOSITE
                ? null //TODO TL-1504 Add CompositeMessage building when Scatter/Gather is implemented
                : new SingleMessageImpl<>(intermediateMessage, payload);
    }

    /**
     * Update the history and child list for the parent of the input response message.
     *
     * @param mpfIntermediateMessage Input response message
     * @param latestParentS3         Latest version of parent message
     * @param mpfS3Helper            Helper for s3 ops
     * @return Single of input response message
     */
    private Single<MPFIntermediateMessageV2> updateHistoryForParentMessage(
            MPFIntermediateMessageV2 mpfIntermediateMessage, Message latestParentS3, MPFS3Helper mpfS3Helper) {
        return Single.fromCallable(() -> mpfIntermediateMessage.getMessage().getMessageClass() == ACTIVITY_RESPONSE)
                .flatMap(isActivityResponse -> isActivityResponse
                        ? moveActivityFromChildListToHistory(mpfIntermediateMessage, latestParentS3, mpfS3Helper)
                        : mpfS3Helper.getAndDecodeS3File(MessageKeyUtils
                                        .determineS3MessageKey(mpfIntermediateMessage.getMessage()),
                                mpfIntermediateMessage.getContextLogger())
                        .flatMap(childS3 ->
                                getMessageWithUpdatedHistory(mpfIntermediateMessage, latestParentS3, childS3,
                                        mpfS3Helper)))
                .onErrorReturn(err -> {
                    mpfIntermediateMessage.getContextLogger()
                            .error("Failed to update child list and history for message with id "
                                    + latestParentS3.getMessageProcessingId(), err);
                    return mpfIntermediateMessage;
                });
    }

    /**
     * Populate the input message with its parent's context variables and set the processNetworkId(pnwId) to the
     * parent's pwnId if it is Activity/Decider/Error response and the parent pnwId is not same as the current pnwId.
     *
     * @param mpfIntermediateMessage Input response message
     * @param latestParentS3         Latest version of parent s3 file
     * @param parentStackEntry       Message stack entry for parent decider
     * @param mpfS3Helper            Helper for s3 ops
     * @return Single of input response message, updated with its parent's context variables.
     */
    private Single<MPFIntermediateMessageV2> updateContextVariablesAndProcessNetworkId(
            MPFIntermediateMessageV2 mpfIntermediateMessage,
            Message latestParentS3,
            MessageStackEntry parentStackEntry,
            MPFS3Helper mpfS3Helper) {
        return Single.fromCallable(() -> StringUtils.isBlank(parentStackEntry.getS3VersionId())
                        || latestParentS3.getS3VersionId().equals(parentStackEntry.getS3VersionId()))
                .flatMap(originalParentIsLatest -> originalParentIsLatest
                        ? Single.just(latestParentS3)
                        : mpfS3Helper.getAndDecodeS3File(parentStackEntry, false,
                        mpfIntermediateMessage.getContextLogger()))
                .flatMap(originalParentS3 -> {
                    mpfIntermediateMessage.getMessage().setContextVariables(originalParentS3.getContextVariables());
                    mpfIntermediateMessage
                            .setParentPartitionGroupConfiguration(originalParentS3.getPartitionGroupConfiguration());
                    // temporarily remove s3 details to calculate original message file size
                    MessageS3Detail originalParentS3Details = originalParentS3.getS3Details();
                    originalParentS3.setS3Details(null);
                    mpfIntermediateMessage.setOriginalMessageFileSize(Json.encode(originalParentS3)
                            .map(String::length).map(Long::valueOf).orElse(originalParentS3.getTotalMessageSize()));
                    originalParentS3.setS3Details(originalParentS3Details);
                    latestParentS3.getS3Details()
                            .setRequestDetails(originalParentS3.createMessageRequestDetailForSelf());
                    String parentPnwId = originalParentS3.getContext().getHeaders().getProcessNetworkId();
                    String currentPnwId = mpfIntermediateMessage.getMessage().getContext().getHeaders()
                            .getProcessNetworkId();
                    Single<MPFIntermediateMessageV2> updatedMessage = Single.just(mpfIntermediateMessage);
                    if (!StringUtils.equals(currentPnwId, parentPnwId)) {
                        mpfIntermediateMessage.getContextLogger()
                                .debug("Updating PnwId from {} to {}", currentPnwId, parentPnwId);
                        updatedMessage = Single.fromCallable(() ->
                                updateProcessNetworkId(mpfIntermediateMessage, parentPnwId));
                    }
                    // stashing original parent's contextual owner and authz token for usage later in post-processing
                    mpfIntermediateMessage.setOriginalContextualOwner(
                            originalParentS3.getContext().getHeaders().getContextualOwner());
                    mpfIntermediateMessage.setOriginalAuthzToken(
                            originalParentS3.getContext().getHeaders().getContext().getAuthzToken());
                    return updatedMessage;
                }).doOnError(err -> mpfIntermediateMessage.getContextLogger()
                        .error("Failed to update context variables and process network id for message with id "
                                + parentStackEntry.getMessageProcessingId(), err));
    }

    /**
     * Update the headers of the given message with the given process network id
     *
     * @param mpfIntermediateMessage Message with headers to update
     * @param newProcessNetworkId    New process network id to set on message headers
     * @return Updated intermediate message
     * @throws NoSuchFieldException   If eventHeaders field doesn't exist on message headers
     * @throws IllegalAccessException If unable to access headers process network field to apply update
     */
    private MPFIntermediateMessageV2 updateProcessNetworkId(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                            String newProcessNetworkId)
            throws NoSuchFieldException, IllegalAccessException {
        EventHeaders headers = mpfIntermediateMessage.getContext().headers().event();

        Class<CoreHeadersImpl> clazz = CoreHeadersImpl.class;
        Field eventHeaders = clazz.getDeclaredField("eventHeaders");
        eventHeaders.setAccessible(true);

        HeadersInternalRequestHeaderV2 headerV2 = (HeadersInternalRequestHeaderV2) eventHeaders.get(headers);
        Field processNetworkId = HeadersInternalRequestHeaderV2.class.getDeclaredField("processNetworkId");
        processNetworkId.setAccessible(true);
        processNetworkId.set(headerV2, newProcessNetworkId);

        mpfIntermediateMessage.getContextLogger().debug("PnwId is updated {} ", headers.processNetworkId());
        return mpfIntermediateMessage;
    }

    /**
     * Updates with child message history for the request message when a response is received
     * 1. Copy the request message from childList of parent
     * 2. Copy over child history into childHistoryEntry of parent
     * 3. Copy the response message into history
     * 4. Return the input MPFIntermediateMessageV2 instance back
     *
     * @param mpfIntermediateMessage mpfIntermediateMessage
     * @return Single of MPFIntermediateMessageV2 that came in as input
     */
    protected Single<MPFIntermediateMessageV2> getMessageWithUpdatedHistory(
            MPFIntermediateMessageV2 mpfIntermediateMessage, Message parentS3, Message childS3,
            MPFS3Helper mpfS3Helper) {
        Message message = updateParentS3Object(mpfIntermediateMessage, parentS3, childS3);
        return mpfS3Helper.saveMPFMessageToS3(message, MessageKeyUtils.determineS3MessageKey(parentS3))
                .ignoreElement().toSingleDefault(mpfIntermediateMessage).onErrorReturn(err -> {
                    mpfIntermediateMessage.getContextLogger().error("Error saving message with updated history.", err);
                    return mpfIntermediateMessage;
                });
    }

    /**
     * Update the parent message s3 object.
     *
     * @param mpfIntermediateMessage Intermediate message
     * @param parentS3               Parent message s3 entry
     * @param childS3                Child message s3 entry
     * @return Updated parent s3 object
     */
    private Message updateParentS3Object(MPFIntermediateMessageV2 mpfIntermediateMessage, Message parentS3,
                                         Message childS3) {
        //Add request message from childList to history
        List<MessageChildListEntry> childList = parentS3.getS3Details().getChildList().stream()
                .filter(childListEntry -> mpfIntermediateMessage.getMessage().getMessageProcessingId()
                        .equals(childListEntry.getMessageProcessingId()))
                .collect(Collectors.toList());
        if (childList.isEmpty()) {
            mpfIntermediateMessage.getContextLogger()
                    .warn("No matching child found in child list with s3MessageKey: {}",
                            mpfIntermediateMessage.getMessage().getS3MessageKey());
            return parentS3;
        } else if (childList.size() > 1) {
            mpfIntermediateMessage.getContextLogger()
                    .warn("Duplicate child entries found in child list with s3MessageKey: {}."
                                    + " Picking the first one for history updation",
                            mpfIntermediateMessage.getMessage().getS3MessageKey());
        }

        //DECIDER_REQUEST history is populated with its child history
        List<MessageHistoryEntry> parentHistory = parentS3.getS3Details().getHistory();
        if (parentHistory == null) {
            parentHistory = new ArrayList<>();
        }
        MessageHistoryEntry requestHistoryEntry = MessageHistoryEntry.convertToHistoryEntry(childList.get(0));
        requestHistoryEntry.setResponse(MessageChildResponseDetails
                .convertToMessageResponseDetail(mpfIntermediateMessage.getMessage()));
        removeDownstreamContextVariablesFromHistory(childS3.getS3Details().getHistory());
        requestHistoryEntry.withChildHistoryList(childS3.getS3Details().getHistory());
        if (mpfIntermediateMessage.getMessage().getMessageClass() == ERROR_RESPONSE) {
            requestHistoryEntry.getResponse()
                    .setErrorDetails(new MessageErrorDetails(mpfIntermediateMessage.getMessage().getMessageError()));
        }
        parentHistory.add(requestHistoryEntry);
        parentS3.getS3Details().setHistory(parentHistory);
        parentS3.getS3Details().getChildList().removeIf(childEntry -> childEntry.getMessageProcessingId()
                .equals(mpfIntermediateMessage.getMessage().getMessageProcessingId()));
        return parentS3;
    }

    /**
     * Remove all references to downstream context variables when populating the child history list.
     *
     * @param childHistory Child history entries to remove context variables from.
     */
    private void removeDownstreamContextVariablesFromHistory(List<MessageHistoryEntry> childHistory) {
        if (CollectionUtils.isNotEmpty(childHistory)) {
            childHistory.forEach(childHistoryEntry -> {
                if (childHistoryEntry.getContextVariables() != null) {
                    childHistoryEntry.getContextVariables().clear();
                }
                if (childHistoryEntry.getResponse() != null
                        && childHistoryEntry.getResponse().getContextVariables() != null) {
                    childHistoryEntry.getResponse().getContextVariables().clear();
                }
            });
        }
    }

    /**
     * Fetches s3 file for message supplied and updates the context variables, outgoing child requests to history, and
     * childList sections based on whether the outgoing message is a fact or a request respectively.
     * Outbound requests will not have a corresponding response message, so they are saved to the history directly.
     *
     * @param s3MessageKey           full key of S3 file to update
     * @param mpfIntermediateMessage mpfIntermediateMessage
     * @param childRequests          outgoing requests
     * @param deciderReturnV2        decider return with outgoing requests
     * @param timerRequestExists     true if there is an outgoing timer request. false, otherwise
     * @param mpfS3Helper            Helper for s3 ops
     * @return Completable
     */
    private Completable updateS3FileForOutgoingRequests(String s3MessageKey,
                                                        MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                        List<Message> childRequests,
                                                        TLDeciderReturnV2 deciderReturnV2,
                                                        boolean timerRequestExists,
                                                        MPFS3Helper mpfS3Helper) {
        if (childRequests.isEmpty()) {
            return Completable.complete();
        }
        mpfIntermediateMessage.getContextLogger()
                .debug("Writing children to s3 message key: {}", s3MessageKey);
        return mpfS3Helper.getAndDecodeS3File(s3MessageKey, mpfIntermediateMessage.getContextLogger())
                // If don't need to update versionId on an encoded timer request stack, update child list now
                .flatMap(message -> timerRequestExists
                        ? Single.just(message)
                        : updateChildListAndHistory(message, childRequests, deciderReturnV2.getActionType()))
                .map(message -> {
                    // If ignoring a duplicate, it shouldn't affect either the context variables or message state.
                    if (!deciderReturnV2.getActionType().equals(TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE)) {
                        message.setContextVariables(deciderReturnV2.getContextVariables());
                        message.setMessageState(
                                deciderReturnV2.getActionType()
                                        .equals(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE)
                                        ? MPFMessageState.COMPLETED
                                        : MPFMessageState.AWAITING_RESPONSE
                        );
                    }
                    return message;
                }).map(message -> assignUpdatedTransactionId(mpfIntermediateMessage, message))
                .flatMap(message -> mpfS3Helper.saveMPFMessageToS3(message, s3MessageKey)
                        .map(s3Id -> message))
                .flatMapCompletable(message -> Observable.fromIterable(childRequests)
                        // Save the versionId that the context variables were saved with
                        .flatMapCompletable(outgoingMessage -> updateParentVersionIdOnStack(outgoingMessage,
                                message.getS3VersionId(), mpfIntermediateMessage.getContextLogger()))
                        // If there is a timer request, create the history entry now with the context variable version
                        .andThen(Single.defer(() -> timerRequestExists
                                ? updateChildListAndHistory(message, childRequests, deciderReturnV2.getActionType())
                                : Single.just(message)))
                        // If sending a response, update it with the new history so it doesn't get overwritten
                        .map(updatedParentMessage -> updateS3DetailsForParentAndMatchingResponse(updatedParentMessage,
                                childRequests,  mpfIntermediateMessage))
                        // Create outbound messages and add those to the history of the parent
                        .flatMap(updatedParentMessage ->
                                createAllOutgoingOutboundMessages(childRequests, mpfIntermediateMessage, mpfS3Helper)
                                        .flatMap(outboundMessages -> {
                                            childRequests.addAll(outboundMessages);
                                            return addOutboundMessagesToHistory(updatedParentMessage,
                                                    s3MessageKey, outboundMessages, deciderReturnV2,
                                                    timerRequestExists, mpfS3Helper);
                                        }))
                        .ignoreElement())
                .doOnError(err -> mpfIntermediateMessage.getContextLogger()
                        .error("Failed to update childList and context variables to S3 for file "
                                + s3MessageKey, err));
    }

    /**
     * Adds updated transaction object id in case of pause, if applicable.
     *
     * @param mpfIntermediateMessage Request message
     * @param message                Message being updated
     * @return Message being updated
     */
    private static Message assignUpdatedTransactionId(
            MPFIntermediateMessageV2 mpfIntermediateMessage, Message message) {
        return StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId())
                && StringUtils.equals(
                mpfIntermediateMessage.getMessage().getMessageProcessingId(), message.getMessageProcessingId())
                ? message.withTransactionObjectId(mpfIntermediateMessage.getMessage().getTransactionObjectId())
                : message;
    }

    /**
     * If the message for which we are updating the s3Details uses the same message key as an outgoing message,
     * combine the latest s3 details from the parent with the matching outgoing message. This will update both the
     * parent message being saved to s3 now and the response message that will be saved to s3 on publish
     *
     * @param parentMessage          Parent message file pulled from s3 with latest s3 details
     * @param childMessages          Outgoing messages
     * @param mpfIntermediateMessage Processed intermediate message
     * @return Updated parent message to use when saving the s3Details for this set of outgoing messages
     */
    private Message updateS3DetailsForParentAndMatchingResponse(Message parentMessage, List<Message> childMessages,
                                                                MPFIntermediateMessageV2 mpfIntermediateMessage) {
        Message updatedMessage = parentMessage;
        ContextLogger logger = mpfIntermediateMessage.getContextLogger();
        if (childMessages.stream().anyMatch(message -> message.getMessageClass().isResponse)) {
            List<Message> matchingChildMessages = childMessages.stream().filter(outgoingMessage ->
                    outgoingMessage.getMessageProcessingId().equals(parentMessage.getMessageProcessingId()))
                    .collect(Collectors.toList());
            if (CollectionUtils.isEmpty(matchingChildMessages)) {
                logger.warn("No outgoing messages were found with s3MessageKey of the parent decider {} "
                                + "despite publishing a response.",
                        parentMessage.getS3MessageKey());
            } else {
                if (matchingChildMessages.size() > 1) {
                    logger.warn("{} outgoing messages were found with the s3MessageKey of the parent decider"
                                    + " {}, will use first message ",
                            matchingChildMessages.size(), parentMessage.getS3MessageKey());
                }
                Message matchingMessage = matchingChildMessages.get(0);
                MessageRequestDetail updatedRequestDetails =
                        Optional.ofNullable(parentMessage.getS3Details().getRequestDetails())
                                .orElse(matchingMessage.getS3Details().getRequestDetails());
                updatedRequestDetails.setRequestTotalMessageSize(calculateAdjustedTotalMessageSize(parentMessage,
                        mpfIntermediateMessage));
                MessageS3Detail updatedS3Details = matchingMessage.getS3Details()
                        .withHistory(parentMessage.getS3Details().getHistory())
                        .withChildList(parentMessage.getS3Details().getChildList())
                        .withRequestDetails(updatedRequestDetails);
                updatedMessage = matchingMessage.withS3Details(updatedS3Details);
            }
        }
        return updatedMessage;
    }

    /**
     * On the given outgoing message, set the version id on the latest stack entry if there is a stack.
     * For timer request messages, sets the version id on the stack encoded in the submit message timer payload.
     *
     * @param outgoingMessage Outgoing message to set the versionId on the stack
     * @param parentVersionId Latest S3 version id of parent message for outgoing message
     * @param logger          Context logger
     * @return Completable
     */
    private Completable updateParentVersionIdOnStack(Message outgoingMessage, String parentVersionId,
                                                     ContextLogger logger) {
        return Single.fromCallable(() -> outgoingMessage.getMessageClass().isRequest
                        && CollectionUtils.isNotEmpty(outgoingMessage.getStack()))
                .flatMapCompletable(messageHasStackToUpdate -> {
                    Completable updateCompletable = Completable.complete();
                    if (messageHasStackToUpdate) {
                        updateCompletable = Completable.fromAction(() ->
                                getLatestMessageStackEntry(outgoingMessage).setS3VersionId(parentVersionId));
                    } else if (outgoingMessage.getPayloadSchemaName().startsWith(TIMER_MESSAGE_PAYLOAD_SCHEMA)) {
                        updateCompletable =
                                updateVersionIdOnTimerMessageStack(outgoingMessage, parentVersionId, logger);
                    }
                    return updateCompletable;
                });
    }

    /**
     * Sets the version id on the stack encoded in the submit message timer payload for the outgoing timer message.
     *
     * @param outgoingTimerMessage Outgoing timer message to set the versionId on the stack encoded in the payload
     * @param parentVersionId      Latest S3 version id of parent message for outgoing timer message
     * @param logger               Context logger
     * @return Completable
     */
    private Completable updateVersionIdOnTimerMessageStack(Message outgoingTimerMessage, String parentVersionId,
                                                           ContextLogger logger) {
        return Json.IMPL.decodeValueRelaxed(outgoingTimerMessage.getPayload(),
                        MessageServiceManagerTimerMessagePayloadV5.class).toSingle()
                .flatMapCompletable(timerMessagePayload -> {
                    List<MessageStackEntry> timerStack = MessageTimerUtils.decodeMessageStack(timerMessagePayload);
                    if (CollectionUtils.isNotEmpty(timerStack)) {
                        timerStack.get(timerStack.size() - 1).setS3VersionId(parentVersionId);
                        return Json.encode(timerStack).toSingle().map(encodedStack -> {
                            timerMessagePayload.getData().setStack(encodedStack);
                            return timerMessagePayload;
                        }).flatMapCompletable(updatedTimerPayload -> Json.encode(updatedTimerPayload)
                                .toSingle().map(outgoingTimerMessage::withPayload).ignoreElement());
                    } else {
                        return Completable.complete();
                    }
                }).onErrorResumeNext(err -> {
                    logger.warn("Failed to update version id on stack for outgoing submit timer message with id"
                            + MessageKeyUtils.determineS3MessageKey(outgoingTimerMessage)
                            + ", will use the latest version", err);
                    return Completable.complete();
                });
    }

    /**
     * Takes all the outgoing child messages and writes it into two separate lists - one for facts and
     * one for requests. Facts get written to history and child requests are written to childList for the message
     * supplied as input and returned.
     *
     * @param message  Message that needs updating
     * @param children outgoing messages
     * @return updated message
     */
    private Single<Message> updateChildListAndHistory(Message message, List<Message> children,
                                                      TLDeciderReturnV2.ActionType actionType) {
        Map<Boolean, List<Message>> messagesMap = children.stream()
                .collect(Collectors.partitioningBy(childMessage -> childMessage.getMessageClass() == FACT
                        || childMessage.getPayloadSchemaName()
                        .startsWith(FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX)
                        || childMessage.isSendNoResponse()));
        if (actionType == TLDeciderReturnV2.ActionType.SEND_REQUEST) {
            message.getS3Details().getChildList().addAll(messagesMap.get(false).stream()
                    .map(MessageChildListEntry::convertToChildListEntry)
                    .collect(Collectors.toList()));
        }
        message.getS3Details().getHistory().addAll(messagesMap.get(true).stream()
                .map(MessageHistoryEntry::convertToHistoryEntry)
                .collect(Collectors.toList()));
        return Single.just(message);
    }

    /**
     *
     * @param parentMessage      Parent message file with history to be updated
     * @param parentMessageS3Key S3 message key used to access parent message file
     * @param outboundMessages   Outgoing outbound messages created for outgoing multi-region messages
     * @param deciderReturnV2    decider return which specified the outgoing messages
     * @param timerRequestExists True if a timer request was specified on the decider return. false, otherwise.
     *                           Indicates if there are other child list/history updates that still need to be saved.
     * @param mpfS3Helper        Helper for s3 ops
     * @return Parent message with updated history.
     */
    private Single<Message> addOutboundMessagesToHistory(Message parentMessage,
                                                         String parentMessageS3Key,
                                                         List<Message> outboundMessages,
                                                         TLDeciderReturnV2 deciderReturnV2,
                                                         boolean timerRequestExists,
                                                         MPFS3Helper mpfS3Helper) {
        return updateChildListAndHistory(parentMessage, outboundMessages, deciderReturnV2.getActionType())
                .flatMap(updatedMessage -> timerRequestExists || CollectionUtils.isNotEmpty(outboundMessages)
                        ? mpfS3Helper.saveMPFMessageToS3(updatedMessage, parentMessageS3Key)
                        .map(ign -> updatedMessage)
                        : Single.just(updatedMessage));
    }

    /**
     * When an ACTIVITY_RESPONSE message is received, the activity request is removed from childList
     * and appended to history.The response payload gets appended to the same.
     *
     * @param mpfIntermediateMessage mpfIntermediateMessage
     * @param parentS3               Parent Message
     * @param mpfs3Helper            Helper for s3 ops
     * @return Single of MPFIntermediateMessageV2
     */
    private Single<MPFIntermediateMessageV2> moveActivityFromChildListToHistory(
            MPFIntermediateMessageV2 mpfIntermediateMessage, Message parentS3, MPFS3Helper mpfs3Helper) {
        List<MessageChildListEntry> childList = parentS3.getS3Details().getChildList().stream()
                .filter(child ->
                        mpfIntermediateMessage.getMessage().getMessageProcessingId()
                                .equals(child.getMessageProcessingId()))
                .collect(Collectors.toList());
        if (childList.isEmpty()) {
            mpfIntermediateMessage.getContextLogger()
                    .warn("No matching child found in child list with s3MessageKey: {}",
                            mpfIntermediateMessage.getMessage().getS3MessageKey());
            return Single.just(mpfIntermediateMessage);
        } else if (childList.size() > 1) {
            mpfIntermediateMessage.getContextLogger()
                    .warn("Duplicate child entries found in child list with s3MessageKey: "
                            + "{}", mpfIntermediateMessage.getMessage().getS3MessageKey());
            return Single.just(mpfIntermediateMessage);
        }
        return updateAndSaveParentS3Obj(mpfIntermediateMessage, parentS3, childList, mpfs3Helper)
                .onErrorReturn(err -> {
                    mpfIntermediateMessage.getContextLogger()
                            .error("Error moving activity from child list to history", err);
                    return mpfIntermediateMessage;
                });
    }

    /**
     * Update and save the parent s3 obj.
     *
     * @param mpfIntermediateMessage Intermediate message
     * @param parentS3               Parent S3 object
     * @param childList              Child List
     * @param mpfS3Helper            Helper for s3 ops
     * @return Single of intermediate message
     */
    private Single<MPFIntermediateMessageV2> updateAndSaveParentS3Obj(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                                      Message parentS3,
                                                                      List<MessageChildListEntry> childList,
                                                                      MPFS3Helper mpfS3Helper) {
        return Single.defer(() -> {
            updateParentS3Obj(mpfIntermediateMessage, parentS3, childList);
            return mpfS3Helper.saveMPFMessageToS3(parentS3, MessageKeyUtils.determineS3MessageKey(parentS3))
                    .ignoreElement()
                    .doOnError(err ->
                            mpfIntermediateMessage.getContextLogger().warn("Failed to write history. Error: ", err))
                    .onErrorComplete()
                    .toSingleDefault(mpfIntermediateMessage);
        });

    }

    /**
     * Update the parent s3 object history and child list.
     *
     * @param mpfIntermediateMessage Intermediate message
     * @param parentS3               Parent s3 object
     * @param childList              Child List
     */
    private void updateParentS3Obj(MPFIntermediateMessageV2 mpfIntermediateMessage, Message parentS3,
                                   List<MessageChildListEntry> childList) {
        List<MessageHistoryEntry> currentHistory = parentS3.getS3Details().getHistory();
        if (currentHistory == null) {
            currentHistory = new ArrayList<>();
        }
        MessageHistoryEntry requestEntry = MessageHistoryEntry.convertToHistoryEntry(childList.get(0));
        requestEntry.setResponse(MessageChildResponseDetails
                .convertToMessageResponseDetail(mpfIntermediateMessage.getMessage()));
        currentHistory.add(requestEntry);
        parentS3.getS3Details().withHistory(currentHistory);
        parentS3.getS3Details().getChildList().removeIf(child -> child.getMessageProcessingId()
                .equals(mpfIntermediateMessage.getMessage().getMessageProcessingId()));
    }

    /**
     * Calculate the new message size for a given message by adding the difference in message file sizes.
     *
     * @param processedMessage Intermediate processed message
     * @param latestMessage    Latest version of the message to adjust totalMessageSize to
     * @return totalMessageSize for latestMessage.
     */
    private long calculateAdjustedTotalMessageSize(Message latestMessage, MPFIntermediateMessageV2 processedMessage) {
        MessageRequestDetail messageRequestDetail = latestMessage.getS3Details().getRequestDetails();
        // If message was reprocessed and latest parent message is now a response, keep same requestTotalMessageSize
        // Will not include latest s3Details additions, but should be rare and have low to none impact
        if (!latestMessage.getMessageClass().isRequest) {
            return messageRequestDetail.getRequestTotalMessageSize();
        }
        // If no request details/originalFileSize, then this is a decider request immediately publishing its response
        long originalTotalMessageSize = Optional.ofNullable(latestMessage.getS3Details().getRequestDetails())
                .map(MessageRequestDetail::getRequestTotalMessageSize)
                .orElse(processedMessage.getMessage().getTotalMessageSize());
        long originalMessageFileSize = processedMessage.getOriginalMessageFileSize()
                .orElse((long) Json.encode(processedMessage.getMessage()).orElse("").length());
        // Exclude requestDetails from requestTotalMessageSize because will be removed on replay.
        latestMessage.getS3Details().setRequestDetails(null);
        long latestMessageFileSize = Json.encode(latestMessage).map(String::length)
                .orElse((int) originalTotalMessageSize);
        long adjustedRequestTotalMessageSize =
                (originalTotalMessageSize - originalMessageFileSize) + latestMessageFileSize;
        latestMessage.getS3Details().setRequestDetails(messageRequestDetail);
        return adjustedRequestTotalMessageSize;
    }
}
