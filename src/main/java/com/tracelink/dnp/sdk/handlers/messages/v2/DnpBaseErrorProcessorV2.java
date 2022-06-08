/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.createMpfErrorMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInSingle;


/**
 * The class for DnpBaseErrorProcessorRxV2 for base processing of decider error messages.
 * Created by astucki 29MAR2022
 */
public abstract class DnpBaseErrorProcessorV2 extends DnpBaseDeciderProcessorV2 {

    protected static final String MESSAGE_HANDLER_TYPE_ERROR_TIMER_TAG_VALUE = "error";
    private static final DnpContextBuilder.BuilderType BUILDER_TYPE = DnpContextBuilder.BuilderType.RX;

    protected DnpBaseErrorProcessorV2(DnpMessageProcessorV2Builder builder) {
        super(builder);
    }

    @Override
    public Completable register(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable
                .fromRunnable(() -> messageHandlerRegistry.getErrorHandlers().addErrorHandler(this));
    }

    @Override
    public Completable unregister(TLContext context, TLMessageHandlerRegistry messageHandlerRegistry) {
        return Completable
                .fromRunnable(() -> messageHandlerRegistry.getErrorHandlers().removeErrorHandler(this));
    }

    protected abstract <T extends TLObject> Single<TLDeciderReturnV2> handleMessage(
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
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunctionV2(defaultLogger))
                .flatMap(deciderMessageReturn -> wrapMetricInSingle(postProcess(messageV2,
                        deciderMessageReturn), postProcessingTimer))
                .onErrorResumeNext(err -> handleError(messageV2, err));
    }

    private Single<List<MPFPayloadBase>> postProcess(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                     TLDeciderReturnV2 deciderReturn) {
        return validateDeciderReturn(deciderReturn)
                .andThen(Single.defer(() -> updateMessageHeaderInternalFromContext(mpfIntermediateMessage))
                        .flatMap(intermediateMessage -> handleErrorDeciderReturn(intermediateMessage, deciderReturn)));
    }

    /**
     * Handle Error from Error handler. Retrieves the parent message of the failed message so that its parent (if one
     * exists) can be notified that the request ended in error.
     *
     * @param messageV2 Message processed by error handler
     * @param err Encountered error
     * @return Single List of a single error response message
     */
    private Single<List<MPFPayloadBase>> handleError(MPFIntermediateMessageV2 messageV2, Throwable err) {
        defaultLogger.info("Error thrown from Decider error handler. Updating caller s3 history");
        EnvironmentManagerMpfErrorPayloadV1 payload =
                (EnvironmentManagerMpfErrorPayloadV1) messageV2.getDecodedPayload();
        defaultLogger.debug(() -> "Found messageInError with messageProcessingId "
                + payload.getData().getMessageProcessingId());
        if (messageV2.getMessage().getStack().size() < 1) {
            defaultLogger.warn("Message with messageProcessingID {} does not have a "
                            + "stack. Something must have gone wrong",
                    payload.getData().getMessageProcessingId());
            return Single.error(err);
        } else {
            return getErrorResponesMessage(messageV2, err,
                    MessageUtils.createDNPMessageHeader(messageV2.getUpdatedHeader()));
        }
    }

    /**
     * Get the parent message from s3 and send an error response message to its caller if one exists.
     *
     * @param messageV2 Intermediate message
     * @param err Encountered error
     * @param header Message Header
     * @return Single List of a single error response message
     */
    private Single<List<MPFPayloadBase>> getErrorResponesMessage(MPFIntermediateMessageV2 messageV2,
                                                                Throwable err,
                                                                DNPMessageHeaderInternal header) {
        MessageStackEntry parentMessageEntry =
                messageV2.getMessage().getStack().get(messageV2.getMessage().getStack().size() - 1);
        return mpfS3Helper.getAndDecodeS3File(parentMessageEntry.getMessageProcessingId(),
                parentMessageEntry.getMessageProcessingStartedTime(), header, mpfS3Client)
                .flatMap(parentMessage -> {
                    if (!parentMessage.getStack().isEmpty()) {
                        MessageStackEntry stackEntry = parentMessage.getStack()
                                .get(parentMessage.getStack().size() - 1);
                        defaultLogger.info("Message with messageProcessingId: {} encountered errors with downstream "
                                + "requests. Notifying parent messageService: {}",
                                parentMessage.getMessageProcessingId(), stackEntry.getMessageService());

                        Single<Optional<TranslateClient>> translateClientSingle = disableTranslate
                                ? Single.just(Optional.empty())
                                : getTranslateClient(messageV2).flatMap(client -> Single.just(Optional.of(client)));
                        return translateClientSingle
                                .flatMap(translateClient -> createMpfErrorMessage(messageV2.getContextLogger(),
                                parentMessage.getStack().get(parentMessage.getStack().size() - 1).getMessageService(),
                                parentMessage,
                                parentMessage.getMessageProcessingId(),
                                parentMessage.getMessageProcessingStartedTime(),
                                parentMessage.getContext().getHeaders(),
                                translateClient,
                                parentMessage.getStack(),
                                parentMessage.getRetrialConfiguration(),
                                0,
                                parentMessage.getStepName(),
                                err,
                                parentMessage.getS3Details())
                                        .map(message -> (MPFPayloadBase) message).map(List::of));
                    } else {
                        defaultLogger.info("Message with messageProcessingId: {} has no stack. No parent to notify",
                                parentMessage.getMessageProcessingId());
                        return Single.just(new ArrayList<MPFPayloadBase>());
                    }
                }).onErrorResumeNext(s3Err -> {
                    defaultLogger.error("Error encountered getting the message that triggered the "
                            + "initial error with messageProcessingId: "
                            + parentMessageEntry.getMessageProcessingId(), s3Err);
                    return Single.error(err);
                });
    }

    /**
     * Handle the return from a decider error processor.
     *
     * @param mpfIntermediateMessage Intermediate message
     * @param deciderReturn          Decider return object
     * @return Single list of messages to publish
     */
    private Single<List<MPFPayloadBase>> handleErrorDeciderReturn(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                                  TLDeciderReturnV2 deciderReturn) {
        String finalMessageProcessingId = mpfIntermediateMessage.getMessage().getMessageProcessingId();
        long finalMessageProcessingStartedTime = mpfIntermediateMessage.getMessage().getMessageProcessingStartedTime();
        Single<List<Message>> factList = updateMessageHeaderInternalFromContext(mpfIntermediateMessage)
                .flatMap(this::getTranslateClient)
                .flatMap(translateClient -> Single.just(deciderReturn.getFactList())
                        .flatMapObservable(Observable::fromIterable)
                        .flatMapSingle(tlFactMessage -> NotificationMessageUtils.validateFact(
                                        tlFactMessage.getMessageType(),
                                        tlFactMessage.getPayload())
                                .flatMap(ign -> createFactErrorTimerMessage(mpfIntermediateMessage,
                                        tlFactMessage, finalMessageProcessingId,
                                        deciderReturn, translateClient))).toList());

        Single<Optional<Message>> requestMessage = validateRequestList(deciderReturn.getRequestList())
                .flatMap(ign -> shouldDeciderResponseBeSent(deciderReturn)
                        ? getTranslateClient(mpfIntermediateMessage)
                        .flatMap(translateClient -> Single.just(deciderReturn.getRequestList().get(0))
                                //TODO TLNK-35975 Update for Scatter/Gather
                                .flatMap(tlRequestMessage -> {
                                    String messageService = deciderReturn.getActionType()
                                            == TLDeciderReturnV2.ActionType.SEND_REQUEST
                                            ? tlRequestMessage.getMessageService() : MessageUtils
                                            .getMessageServiceFromStack(mpfIntermediateMessage.getMessage());
                                    return validateRequestListMessage(
                                            deciderReturn, tlRequestMessage, messageService)
                                            .andThen(Single.defer(() ->
                                                    createDeciderErrorTimerMessage(mpfIntermediateMessage,
                                                            tlRequestMessage, messageService, finalMessageProcessingId,
                                                            finalMessageProcessingStartedTime,
                                                            deciderReturn, translateClient)));
                                })
                        )
                        .map(Optional::of)
                        : Single.just(Optional.empty()));

        return requestMessage.zipWith(factList, (requestOptional, facts) -> {
            List<MPFPayloadBase> messageList = new ArrayList<>(facts);
            requestOptional.ifPresent(messageList::add);
            return messageList;
        }).flatMap(messages -> (deciderReturn.getActionType() == TLDeciderReturnV2.ActionType.SEND_REQUEST
                || deciderReturn.getFactList().size() > 0)
                ? updateS3FileForOutgoingRequests(mpfIntermediateMessage, messages, deciderReturn)
                .toSingleDefault(messages) : Single.just(messages));
    }

    /**
     * Creates message that will be republished to kafka. If the message is a request, delay can be added for backoff.
     *
     * @param mpfIntermediateMessage       Intermediate message
     * @param tlRequestMessage             Request message to send
     * @param messageService               Message service to send to
     * @param messageProcessingId          Message processing ID
     * @param messageProcessingStartedTime Start time of message processing
     * @param deciderReturn                Decider return object
     * @param translateClient              Translate client
     * @return Single of Message
     */
    private Single<Message> createDeciderErrorTimerMessage(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                              TLRequestMessageV2 tlRequestMessage,
                                                              String messageService,
                                                              String messageProcessingId,
                                                              long messageProcessingStartedTime,
                                                              TLDeciderReturnV2 deciderReturn,
                                                              TranslateClient translateClient) {
        if (deciderReturn.isPauseResponse()) {
            return MessageTimerUtils.createErrorRetryTimer(mpfIntermediateMessage,
                    Json.encode(tlRequestMessage.getPayload()).get(), tlRequestMessage.getMessageType(),
                    messageService, messageProcessingId, deciderReturn, translateClient,
                    disableTranslate, defaultLogger);
        } else {
            return createDeciderErrorResponseMessage(mpfIntermediateMessage,
                    tlRequestMessage, messageService, messageProcessingId,
                    messageProcessingStartedTime,
                    deciderReturn, translateClient);
        }
    }

    /**
     * Creates message that will be republished to kafka.
     *
     * @param mpfIntermediateMessage       Intermediate message
     * @param tlFactMessageV2              Fact to create a timer for
     * @param messageProcessingId          Message processing ID
     * @param deciderReturn                Decider return object
     * @param translateClient              Translate client
     * @return Single of Message
     */
    private Single<Message> createFactErrorTimerMessage(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                           TLFactMessageV2 tlFactMessageV2,
                                                           String messageProcessingId,
                                                           TLDeciderReturnV2 deciderReturn,
                                                           TranslateClient translateClient) {
        if (deciderReturn.isPauseResponse()) {
            return MessageTimerUtils.createErrorRetryTimer(mpfIntermediateMessage,
                    Json.encode(tlFactMessageV2.getPayload()).get(), tlFactMessageV2.getMessageType(),
                    null, messageProcessingId, deciderReturn, translateClient,
                    disableTranslate, defaultLogger);
        } else {
            return NotificationMessageUtils.createFactMessage(this.defaultLogger,
                    tlFactMessageV2.getMessageType(), tlFactMessageV2.getPayload(),
                    mpfIntermediateMessage.getUpdatedHeader(),
                    disableTranslate ? Optional.empty() : Optional.of(translateClient));
        }
    }


    /**
     * Creates message that will be republished to kafka.
     *
     * @param mpfIntermediateMessage       Intermediate message
     * @param tlRequestMessage             Request message to send
     * @param messageService               Message service to send to
     * @param messageProcessingId          Message processing ID
     * @param messageProcessingStartedTime Start time of message processing
     * @param deciderReturn                Decider return object
     * @param translateClient              Translate client
     * @return Single of Message
     */
    private Single<Message> createDeciderErrorResponseMessage(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                              TLRequestMessageV2 tlRequestMessage,
                                                              String messageService,
                                                              String messageProcessingId,
                                                              long messageProcessingStartedTime,
                                                              TLDeciderReturnV2 deciderReturn,
                                                              TranslateClient translateClient) {
        Single<Message> deciderResponseMessage;
        Message processedMessage = mpfIntermediateMessage.getMessage();
        List<MessageStackEntry> stack = processedMessage.getStack();
        if (deciderReturn.getActionType() == TLDeciderReturnV2.ActionType.SEND_REQUEST) {
            deciderResponseMessage = RequestMessageUtils.createErrorDeciderRequestMessage(defaultLogger,
                    tlRequestMessage.getMessageType(),
                    tlRequestMessage.getMessageService(),
                    tlRequestMessage.getPayload(),
                    mpfIntermediateMessage,
                    disableTranslate
                            ? Optional.empty()
                            : Optional.of(translateClient),
                    stack, deciderReturn.getPauseDuration());
        } else {
            deciderResponseMessage = RequestMessageUtils.createResponseMessage(this.defaultLogger,
                    tlRequestMessage.getMessageType(),
                    messageService,
                    tlRequestMessage.getPayload(),
                    messageProcessingId,
                    messageProcessingStartedTime,
                    mpfIntermediateMessage.getUpdatedHeader(),
                    disableTranslate
                            ? Optional.empty()
                            : Optional.of(translateClient),
                    stack);
        }
        return deciderResponseMessage;
    }

    /**
     * Get FQN for error message handlers
     *
     * @return FQN(fullyQualifiedName)
     */
    @Override
    public String getFQN() {
        return disableRouting() ? messageService : getPrefix() + messageService;
    }

    @Override
    public String getName() {
        return messageService;
    }
}
