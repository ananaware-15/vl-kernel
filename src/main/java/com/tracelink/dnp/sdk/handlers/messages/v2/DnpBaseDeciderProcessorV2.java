/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.payload.MPFMessage;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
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
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInSingle;

/**
 * The class for BaseDeciderProcessor that has common methods for both rx and non-rx DeciderProcessor
 * Created by itopping 17Dec2021
 */
public abstract class DnpBaseDeciderProcessorV2 extends DnpBaseMessageProcessorV2<TLDeciderReturnV2> {

    protected static final String MESSAGE_HANDLER_TYPE_DECIDER_TIMER_TAG_VALUE = "decider";

    protected DnpBaseDeciderProcessorV2(DnpMessageProcessorV2Builder builder) {
        super(builder);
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
        return Completable.fromRunnable(() -> messageHandlerRegistry.getDeciderHandlers().removeDeciderHandler(this));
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
                .flatMap(message -> wrapMetricInSingle(preProcess(message),preProcessingTimer))
                .flatMap(intMessage -> handleMessageBase(intMessage, intMessage.getDecodedPayload()))
                .retryWhen(MPFErrorHandlingUtil.mpfRetryFunctionV2(defaultLogger))
                .flatMap(deciderMessageReturn -> wrapMetricInSingle(postProcess(messageV2, deciderMessageReturn),
                        postProcessingTimer))
                .onErrorResumeNext(err -> MPFErrorHandlingUtil.handleRequestError(messageV2, disableTranslate, err));
    }

    protected Single<MPFIntermediateMessageV2> preProcess(MPFIntermediateMessageV2 mpfIntermediateMessage) {
        return decodeAndValidatePayload(mpfIntermediateMessage);
    }

    private Single<List<MPFPayloadBase>> postProcess(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                     TLDeciderReturnV2 deciderReturn) {
        return updateMessageHeaderInternalFromContext(mpfIntermediateMessage)
                .flatMap(intermediateMessage -> handleSuccessReturn(intermediateMessage, deciderReturn));
    }

    private Single<List<MPFPayloadBase>> handleSuccessReturn(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                             TLDeciderReturnV2 deciderReturn) {
        List<TLTimerMessageV2> timerMessages = deciderReturn.getTimerList();
        List<MessageStackEntry> stack = mpfIntermediateMessage.getMessage().getStack();
        String messageProcessingId = mpfIntermediateMessage.getMessage().getMessageProcessingId();
        long messageProcessingStartedTime = mpfIntermediateMessage.getMessage().getMessageProcessingStartedTime();
        // If sending a response, pop latest entry if its service matches the incoming message to prevent infinite loops
        if (deciderReturn.getActionType() == TLDeciderReturnV2.ActionType.DECIDER_RESPONSE && stack.size() > 0
                && mpfIntermediateMessage.getMessage().getMessageService()
                .equals(MessageUtils.getMessageServiceFromStack(mpfIntermediateMessage.getMessage()))) {
            MessageStackEntry requestMessage = stack.remove(stack.size() - 1);
            messageProcessingId = requestMessage.getMessageProcessingId();
            messageProcessingStartedTime = requestMessage.getMessageProcessingStartedTime();
        }
        String finalMessageProcessingId = messageProcessingId;
        long finalMessageProcessingStartedTime = messageProcessingStartedTime;
        Single<List<Message>> factList = getTranslateClient(mpfIntermediateMessage)
                .flatMap(translateClient -> Single.just(deciderReturn.getFactList())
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
                                                    createDeciderResponseMessage(mpfIntermediateMessage,
                                                            tlRequestMessage, messageService, finalMessageProcessingId,
                                                            finalMessageProcessingStartedTime,
                                                            deciderReturn, translateClient)));
                                })
                        )
                        .map(Optional::of)
                        : Single.just(Optional.empty()));

        Single<List<Message>> timersInternal = getTranslateClient(mpfIntermediateMessage)
                .flatMap(translateClient -> Single.just(timerMessages)
                        .flatMapObservable(Observable::fromIterable)
                        .flatMapSingle(timerMessage -> MessageTimerUtils.createTimer(mpfIntermediateMessage,
                                        Json.encode(timerMessage.getPayload()).get(),
                                        timerMessage.getMessageType(), timerMessage.getTimerName(),
                                        mpfIntermediateMessage.getMessage().getMessageProcessingId(),
                                        timerMessage.getMsUntilExecute(),
                                        translateClient, disableTranslate,
                                        this.defaultLogger
                                )
                        ).toList());

        return requestMessage.zipWith(factList, (requestOptional, facts) -> {
            List<MPFPayloadBase> messageList = new ArrayList<>(facts);
            requestOptional.ifPresent(messageList::add);
            return messageList;
        }).zipWith(timersInternal, (messageInternals, timers) -> {
            this.defaultLogger.info("Indra's code is executing!");
            messageInternals.addAll(timers);
            return messageInternals;
        });
    }

    protected Single<List<MPFPayloadBase>> validateRequestList(List<TLRequestMessageV2> requestList) {
        if (requestList == null || requestList.size() == 0) {
            return Single.error(new MPFBadRequestException("requestList on decider response cannot be empty."));
        } else if (requestList.size() > 1) {
            return Single.error(new MPFBadRequestException("Scatter/Gather not implemented yet, "
                    + "requestList on decider response cannot have more than one entry."));
        } else {
            return Single.just(new ArrayList<>());
        }
    }

    protected boolean shouldDeciderResponseBeSent(TLDeciderReturnV2 deciderReturn) {
        TLRequestMessageV2 response = deciderReturn.getRequestList().get(0);
        return !(deciderReturn.getActionType() == TLDeciderReturnV2.ActionType.DECIDER_RESPONSE
                && ((StringUtils.isEmpty(response.getMessageType())
                && StringUtils.isEmpty(response.getMessageService())
                && response.getPayload() == null)
                || (messageType.equals(response.getMessageType())
                && messageService.equals(response.getMessageService()))));
    }

    /**
     * Validates an outgoing Request message, depending on if it is a Response or Request
     *
     * @param deciderReturn          Decider return
     * @param tlRequestMessage       Message to validate
     * @param responseMessageService messageService for decider response
     * @return Completable for validating
     */
    protected Completable validateRequestListMessage(TLDeciderReturnV2 deciderReturn,
                                                   TLRequestMessageV2 tlRequestMessage,
                                                   String responseMessageService) {
        return deciderReturn.getActionType() == TLDeciderReturnV2.ActionType.SEND_REQUEST
                ? RequestMessageUtils.validateRequest(tlRequestMessage.getMessageType(),
                tlRequestMessage.getMessageService(), tlRequestMessage.getPayload())
                : RequestMessageUtils.validateDeciderResponseMessage(tlRequestMessage.getMessageType(),
                responseMessageService, tlRequestMessage.getPayload());
    }

    /**
     * Creates the outgoing Request message, depending on if it is a Response or Request.
     *
     * @param mpfIntermediateMessage            Decider message for which the request/response is being sent.
     * @param tlRequestMessage                  Message to send from decider response.
     * @param messageService                    Message service for decider response.
     * @param messageProcessingId               Message processing id for response message.
     * @param messageProcessingStartedTime      Message processing start time for response message.
     * @param deciderReturn                     Decider return object
     * @param translateClient                   Translate client.
     * @return Message object created for the outgoing request/response message.
     */
    private Single<Message> createDeciderResponseMessage(MPFIntermediateMessageV2 mpfIntermediateMessage,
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
            // If sending a request, add the current message to the stack if not already present
            if (!(stack.size() > 0 && processedMessage.getMessageService()
                    .equals(MessageUtils.getMessageServiceFromStack(processedMessage)))) {
                stack.add(new MessageStackEntry()
                        .withMessageProcessingId(processedMessage.getMessageProcessingId())
                        .withMessageType(processedMessage.getMessageType())
                        .withMessageService(processedMessage.getMessageService())
                        .withMessagePublishedTime(processedMessage.getMessagePublishedTime())
                        .withMessageProcessingStartedTime(processedMessage.getMessageProcessingStartedTime())
                        .withOriginatingApplication(mpfIntermediateMessage.getUpdatedHeader().getContext()
                                .getAppName()));
            } else if (stack.size() > 0) {
                // If receiving a response, the caller is in the stack but should update its message type
                stack.add(stack.remove(stack.size() - 1).withMessageType(processedMessage.getMessageType()));
            }
            deciderResponseMessage = deciderReturn.getRetrialConfiguration() != null
                    ? RequestMessageUtils.createRequestMessage(this.defaultLogger,
                    tlRequestMessage.getMessageType(), messageService,
                    tlRequestMessage.getPayload(),
                    mpfIntermediateMessage.getUpdatedHeader(),
                    disableTranslate
                            ? Optional.empty()
                            : Optional.of(translateClient),
                    stack, new MessageOptions().withRetrialConfiguration(deciderReturn.getRetrialConfiguration()))
                    : RequestMessageUtils.createRequestMessage(this.defaultLogger,
                    tlRequestMessage.getMessageType(), messageService,
                    tlRequestMessage.getPayload(),
                    mpfIntermediateMessage.getUpdatedHeader(),
                    disableTranslate
                            ? Optional.empty()
                            : Optional.of(translateClient),
                    stack);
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

    protected <T extends TLObject> MPFMessage<T> getDeciderMessageWrapper(MPFIntermediateMessageV2 intermediateMessage,
                                                                          T payload) {
        return intermediateMessage.getMessage().getMessageClass() == MPFMessageClass.COMPOSITE
                ? null //TODO TLNK-35975 Add CompositeMessage building when Scatter/Gather is implemented
                : new SingleMessageImpl<>(intermediateMessage, payload);
    }
}
