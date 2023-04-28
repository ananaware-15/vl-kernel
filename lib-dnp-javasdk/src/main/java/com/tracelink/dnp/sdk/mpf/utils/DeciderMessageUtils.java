/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.messages.TLActivityRequestMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnError;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLEndProcessingMessage;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLStartProcessingMessage;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.stack.MPFStackEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.stack.MPFStackInternal;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.common.util.Guid;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.functions.Function;
import org.apache.commons.lang3.StringUtils;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.ACTIVITY_MESSAGE_SERVICE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.DECIDER_MESSAGE_SERVICE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.NOTIFICATION_MESSAGE_SERVICE_TYPE;

/**
 * Util class for decider message
 */
public class DeciderMessageUtils {
    /**
     * The method to create a instance of MessageInternal according to the decider return
     *
     *
     * @param defaultLogger      - logger to log error messages
     * @param preMessageInternal - the previous MessageInternal
     * @param deciderMessage     - the return of decider
     * @param translate          - translateClient to translate payload
     * @return an MessageInternal instance
     */
    public static Single<MessageInternal> createDecisionMessageInternal(ContextLogger defaultLogger,
                                                                        MessageInternal preMessageInternal,
                                                                        TLDeciderMessage deciderMessage,
                                                                        Optional<TranslateClient> translate) {

        String messageType = deciderMessage.getMessageType();
        String messageService = deciderMessage.getMessageService();
        String payload = translate.isEmpty() ? Json.encode(deciderMessage.getPayload())
                .onFailure(error -> defaultLogger
                        .error("Error occurred during createDecisionMessageInternal encoding"
                                + " of translated payload:", error))
                .orElseThrow(IllegalArgumentException::new)
                : MessageUtils.translatePayloadAct(Json.encode(deciderMessage.getPayload())
                .onFailure(error -> defaultLogger
                        .error("Error occurred during createDecisionMessageInternal encoding"
                                + " of translated payload:", error))
                .orElseThrow(IllegalArgumentException::new), translate.get());

        return validateDeciderMessage(deciderMessage)
                .andThen(Single.fromCallable(() -> MessageUtils.updateMPFContextForHistory(preMessageInternal)))
                .zipWith(getMessageClassFromReturn(deciderMessage), DeciderMessageUtils::updateMPFHeaderAndContext)
                .flatMap(mpfMessageInternal
                        -> generateMPFMessageForDecision(messageType, messageService, mpfMessageInternal, payload));
    }

    /**
     * Validate the deciderMessage that returned by DeciderMessageReturnSuccess
     *
     * @param deciderMessage - deciderMessage from DeciderMessageReturnSuccess
     * @return Completable
     */
    private static Completable validateDeciderMessage(TLDeciderMessage deciderMessage) {
        if (deciderMessage == null) {
            return Completable.error(new MPFBadRequestException("deciderMessage is null"));
        } else if (StringUtils.isEmpty(deciderMessage.getMessageType())) {
            return Completable.error(new MPFBadRequestException("message type from deciderMessage is empty"));
        } else if (StringUtils.isEmpty(deciderMessage.getMessageService())) {
            return Completable.error(new MPFBadRequestException("message service from deciderMessage is empty"));
        } else if (deciderMessage.getPayload() == null) {
            return Completable.error(new MPFBadRequestException("payload from deciderMessage is empty"));
        }
        MPFConfigRetriever configRetriever = MPFConfigRetriever.getInstance();

        return configRetriever.getConfigForMessageType(deciderMessage.getMessageType())
                .flatMap(messageType -> configRetriever.getConfigForMessageService(deciderMessage.getMessageService()))
                .flatMapCompletable(messageService -> {
                    String messageServiceType = messageService.getMessageServiceType();
                    if (PropertiesUtils.isLocal()
                            || DECIDER_MESSAGE_SERVICE_TYPE.equalsIgnoreCase(messageServiceType)
                            || ACTIVITY_MESSAGE_SERVICE_TYPE.equalsIgnoreCase(messageServiceType)) {
                        return Completable.complete();
                    } else {

                        if (NOTIFICATION_MESSAGE_SERVICE_TYPE.equalsIgnoreCase(messageServiceType)) {
                            String errMsg = "decider message can't send message to notification message service, "
                                    + "please use facts";
                            return Completable.error(new MPFBadRequestException(errMsg));
                        } else {
                            String errMsg = String.format("Invalid message service type: %s", messageServiceType);
                            return Completable.error(new MPFInternalServerErrorException(errMsg));
                        }
                    }
                });
    }

    private static Single<MPFMessageClass> getMessageClassFromReturn(TLDeciderMessage deciderMessage) {
        return Single.fromCallable(() -> {
            if (deciderMessage instanceof TLStartProcessingMessage) {
                return MPFMessageClass.DECIDER_REQUEST;
            } else if (deciderMessage instanceof TLActivityRequestMessage) {
                return MPFMessageClass.ACTIVITY_REQUEST;
            } else if (deciderMessage instanceof TLEndProcessingMessage) {
                return MPFMessageClass.DECIDER_RESPONSE;
            } else {
                throw new MPFBadRequestException("Invalid class type for TLDeciderMessage");
            }
        });
    }

    /**
     * Generate MPFHeaderInternal for start message processing.
     *
     * @param messageType    MessageType
     * @param messageService MessageService
     * @param messageClass   MessageClass
     * @param messageKeyId   MessageKeyId
     * @return MPFHeaderInternal
     */
    private static Single<MPFHeaderInternal> generateMPFHeaderForDecision(String messageType,
                                                                          String messageService,
                                                                          MPFMessageClass messageClass,
                                                                          String messageKeyId) {


        return MessageUtils.getPayloadSchemaNameForMessageType(messageType)
                .map(payloadSchemaName -> {
                    MPFHeaderInternal mpfHeaderInternal = new MPFHeaderInternal();
                    mpfHeaderInternal.setPayloadSchemaName(payloadSchemaName);
                    mpfHeaderInternal.setMessageKeyId(messageKeyId);
                    mpfHeaderInternal.setDestinationMessageService(messageService);
                    mpfHeaderInternal.setInputMessageType(messageType);
                    mpfHeaderInternal.setMessageClass(messageClass);
                    mpfHeaderInternal.setPublishTime(MessageUtils.getTimeNow());
                    return mpfHeaderInternal;
                });
    }

    /**
     * Generate a MPF message for a decision point.
     *
     * @param messageType     MessageType
     * @param messageService  MessageService
     * @param messageInternal MessageInternal to build new MessageInternal from
     * @param payload         Payload string
     * @return Single of MessageInternal
     */
    private static Single<MessageInternal> generateMPFMessageForDecision(String messageType,
                                                                         String messageService,
                                                                         MessageInternal messageInternal,
                                                                         String payload) {


        return MessageUtils.getPayloadSchemaNameForMessageType(messageType)
                .map(payloadSchemaName -> {
                    MPFHeaderInternal mpfHeaderInternal = messageInternal.getMpfHeaderInternal();
                    mpfHeaderInternal.setPayloadSchemaName(payloadSchemaName);
                    mpfHeaderInternal.setInputMessageType(messageType);
                    var time = MessageUtils.getTimeNow();
                    mpfHeaderInternal.setPublishTime(time);
                    if (!mpfHeaderInternal.getMessageClass().equals(MPFMessageClass.DECIDER_RESPONSE)) {
                        // for END_MESSAGE_PROCESSING, it has been set from the stack information
                        mpfHeaderInternal.setDestinationMessageService(messageService);
                    } else {
                        var history = messageInternal.getMpfContextInternal().getMpfHistoryInternal().getHistory();
                        var lastEntry = history.get(history.size() - 2);
                        lastEntry.setProcessTime(time - lastEntry.getConsumedTime());
                    }
                    messageInternal.setPayload(payload);
                    return messageInternal;
                });
    }

    // Update history and push/pop stack if necessary
    private static MessageInternal updateMPFHeaderAndContext(MessageInternal messageInternal,
                                                             MPFMessageClass messageClass) {

        MPFContextInternal mpfContextInternal = messageInternal.getMpfContextInternal();
        MessageUtils.bumpUpMessageVersion(mpfContextInternal);
        MPFHeaderInternal mpfHeaderInternal = messageInternal.getMpfHeaderInternal();
        List<MPFStackEntryInternal> stack = mpfContextInternal.getMpfStackInternal().getStack();
        mpfHeaderInternal.setMessageClass(messageClass);
        // Push current information to stack if next step is activity request or sub message processing
        if (messageClass.equals(MPFMessageClass.ACTIVITY_REQUEST)
                || messageClass.equals(MPFMessageClass.DECIDER_REQUEST)) {

            int stackSequenceNumber = stack.size() + 1;
            MPFStackEntryInternal stackEntryInternal = new MPFStackEntryInternal();
            stackEntryInternal.setSequenceNumber(stackSequenceNumber);
            stackEntryInternal.setInputMessgeType(mpfHeaderInternal.getInputMessageType());
            stackEntryInternal.setMessageClass(mpfHeaderInternal.getMessageClass());
            stackEntryInternal.setReturnMessageService(mpfHeaderInternal.getDestinationMessageService());
            stack.add(stackEntryInternal);
        } else if (messageClass.equals(MPFMessageClass.DECIDER_RESPONSE)) {
            // top level processing is done
            if (stack.size() == 0) {
                // Add history and set skip flag because the top level end won't invoke message handler anymore
                mpfHeaderInternal.setNeedSkip(true);
                return MessageUtils.updateMPFContextForHistory(messageInternal);
            } else {
                // Sub processing is done, get the destination message service from stack
                stack.sort(Comparator.comparingInt(MPFStackEntryInternal::getSequenceNumber));
                MPFStackEntryInternal latestEntry = stack.remove(stack.size() - 1);
                String destinationMessageService = latestEntry.getReturnMessageService();
                mpfHeaderInternal.setDestinationMessageService(destinationMessageService);
                //TODO: force it from API to make sure destination message service can't be set by user?
            }
            //TODO Error message class
        }
        return messageInternal;
    }

    /**
     * The method to create a MessageInternal instance for start processing message
     *
     * @param logger                   - contextlogger to log errors
     * @param dnpMessageHeaderInternal - dnp message header
     * @param messageType              - message type
     * @param messageService           - message service
     * @param payload                  - payload
     * @param translateClient          - translateClient
     * @return a instance of MessageInternal for start processing message
     */
    @Deprecated
    public static Single<MessageInternal> createStartMessageInternal(ContextLogger logger,
                                                                     DNPMessageHeaderInternal dnpMessageHeaderInternal,
                                                                     String messageType, String messageService,
                                                                     TLObject payload,
                                                                     Optional<TranslateClient> translateClient) {
        return validateStartMessageProcessingRequest(messageType, messageService, payload)
                .andThen(Single.fromCallable(() -> generateMessageProcessingId(messageService)))
                .flatMap(processingId -> generateMPFHeaderForDecision(messageType, messageService,
                        MPFMessageClass.DECIDER_REQUEST, processingId))
                .map(mpfHeaderInternal -> {
                    MessageInternal messageInternal = new MessageInternal();
                    messageInternal.setMpfContextInternal(generateMPFContextForStartProcessing(mpfHeaderInternal));
                    messageInternal.setDnpMessageHeaderInternal(dnpMessageHeaderInternal);
                    messageInternal.setPayload(MessageUtils.getPayload(logger, payload,
                            "Decider createStartMessageInternal", translateClient));
                    messageInternal.setMpfHeaderInternal(mpfHeaderInternal);
                    return messageInternal;
                });
    }



    /**
     * Validate start message processing request
     *
     * @param messageType    - message type
     * @param messageService - destination message service
     * @param payload        - payload
     * @return Completable
     */
    private static Completable validateStartMessageProcessingRequest(String messageType, String messageService,
                                                                    TLObject payload) {

        if (StringUtils.isEmpty(messageType) || StringUtils.isEmpty(messageService)) {
            String errMsg = String.format("Empty messageType: %s or messageService: %s", messageType, messageService);
            return Completable.error(new MPFBadRequestException(errMsg));
        } else if (payload == null) {
            return Completable.error(new MPFBadRequestException("empty payload"));
        }

        MPFConfigRetriever mpfConfigRetriever = MPFConfigRetriever.getInstance();
        return mpfConfigRetriever.getConfigForMessageType(messageType)
                .flatMap(existedMessageType -> mpfConfigRetriever.getConfigForMessageService(messageService))
                .flatMapCompletable(existedMessageService -> {
                    String messageServiceType = existedMessageService.getMessageServiceType();
                    if (!PropertiesUtils.isLocal()
                            && !DECIDER_MESSAGE_SERVICE_TYPE.equalsIgnoreCase(messageServiceType)) {
                        String errMsg = String.format("Message service to start message processing: %s is not valid, "
                                + "should be decider message service", messageServiceType);
                        return Completable.error(new MPFBadRequestException(errMsg));
                    } else {
                        return Completable.complete();
                    }
                });
    }

    @Deprecated
    private static String generateMessageProcessingId(String messageService) {
        return String.format("%s-%s-%s", messageService, "PROCESS", String.valueOf(Guid.type1()));
    }

    @Deprecated
    private static MPFContextInternal generateMPFContextForStartProcessing(MPFHeaderInternal mpfHeaderInternal) {
        MPFContextInternal mpfContextInternal = new MPFContextInternal();
        mpfContextInternal.setMessageProcessingId(mpfHeaderInternal.getMessageKeyId());
        mpfContextInternal.setMpfStackInternal(new MPFStackInternal());
        mpfContextInternal.setMpfHistoryInternal(new MPFHistoryInternal());
        return mpfContextInternal;
    }

    /**
     * Check whether a messageClass is for decider
     *
     * @param messageClass - message class
     * @return whether is decider message class or not
     */
    public static boolean isDeciderMessageClass(MPFMessageClass messageClass) {
        return MPFMessageClass.ACTIVITY_RESPONSE.equals(messageClass)
                || MPFMessageClass.DECIDER_RESPONSE.equals(messageClass)
                || MPFMessageClass.ERROR_RESPONSE.equals(messageClass)
                || MPFMessageClass.DECIDER_REQUEST.equals(messageClass);
    }

    /**
     * Check whether a messageClass is a response or error response
     *
     * @param messageClass - message class
     * @return whether is response or error response message class or not
     */
    public static boolean isResponseOrErrorMessageClass(MPFMessageClass messageClass) {
        return messageClass.isResponse || MPFMessageClass.ERROR_RESPONSE.equals(messageClass);
    }

    /**
     * Check whether a messageClass is for message flow
     *
     * @param messageClass - message class
     * @return whether is message flow message class or not
     */
    public static boolean isMessageFlowClass(MPFMessageClass messageClass) {
        return MPFMessageClass.MESSAGEFLOW_REQUEST.equals(messageClass)
                || MPFMessageClass.MESSAGEFLOW_RESPONSE.equals(messageClass);
    }

    /**
     * Function to handle Decider Message return
     *
     * @return - TLDeciderMessageReturnSuccess or the corresponding single error if its an error return
     */
    public static Function<TLDeciderMessageReturn,
            Single<TLDeciderMessageReturnSuccess>> handleDeciderMessageReturn() {
        return deciderMessageReturn -> {
            if (deciderMessageReturn == null) {
                return Single.error(new MPFBadRequestException("Empty TLDeciderMessageReturn"));
            } else if ((deciderMessageReturn).isError()) {
                TLMessageErrorResponse errorResponse
                        = ((TLDeciderMessageReturnError) deciderMessageReturn).getErrorResponse();
                return Single.error(MPFErrorHandlingUtil
                        .createDnpExceptionFromTLMessageErrorResponse((errorResponse)));
            } else {
                return Single.fromCallable(() -> (TLDeciderMessageReturnSuccess) deciderMessageReturn);
            }
        };
    }
}
