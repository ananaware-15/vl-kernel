/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.TLActivityRequestMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnError;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLEndProcessingMessage;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLStartProcessingMessage;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackInternal;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.common.util.Guid;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.functions.Function;
import org.apache.commons.lang3.StringUtils;
import org.jetbrains.annotations.NotNull;

import java.util.Comparator;
import java.util.List;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.DECIDER_MESSAGE_SERVICE_TYPE;

/**
 * Util class for decider message
 */
public class DeciderMessageUtils {
    /**
     * The method to create a instance of MessageInternal according to the decider return
     * @param preMessageInternal        - the previous MessageInternal
     * @param deciderMessage            - the return of decider
     * @return  an MessageInternal instance
     */
    public static Single<MessageInternal> createDecisionMessageInternal(MessageInternal preMessageInternal,
                                                                        TLDeciderMessage deciderMessage) {

        String messageType = deciderMessage.getMessageType();
        String messageService = deciderMessage.getMessageService();
        TLObject payload = deciderMessage.getPayload();

        return MPFErrorHandlingUtil.validateDeciderMessage(deciderMessage)
                .andThen(Single.fromCallable(() -> MessageUtils.updateMPFContextForHistory(preMessageInternal)))
                .zipWith(getMessageClassFromReturn(deciderMessage), (mpfMessageInternal, messageClass)
                        -> updateMPFHeaderAndContext(mpfMessageInternal, messageClass, payload))
                .flatMap(mpfMessageInternal
                        -> generateMPFMessageForDecision(messageType, messageService, mpfMessageInternal, payload));
    }

    private static Single<MPFMessageClass> getMessageClassFromReturn(TLDeciderMessage deciderMessage) {
        return Single.fromCallable(() -> {
            if (deciderMessage instanceof TLStartProcessingMessage) {
                return MPFMessageClass.START_MESSAGE_PROCESSING;
            } else if (deciderMessage instanceof TLActivityRequestMessage) {
                return MPFMessageClass.REQUEST;
            } else if (deciderMessage instanceof TLEndProcessingMessage) {
                return MPFMessageClass.END_MESSAGE_PROCESSING;
            } else {
                throw new MPFBadRequestException("Invalid class type for TLDeciderMessage");
            }
        });
    }

    /**
     * Generate MPFHeaderInternal for start message processing.
     *
     * @param messageType MessageType
     * @param messageService MessageService
     * @param messageClass MessageClass
     * @param messageKeyId MessageKeyId
     * @param payload Payload
     * @return MPFHeaderInternal
     */
    private static Single<MPFHeaderInternal> generateMPFHeaderForDecision(String messageType,
                                                                          String messageService,
                                                                          MPFMessageClass messageClass,
                                                                          String messageKeyId,
                                                                          TLObject payload) {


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
     * @param messageType MessageType
     * @param messageService MessageService
     * @param messageInternal MessageInternal to build new MessageInternal from
     * @param payload Payload
     * @return Single of MessageInternal
     */
    private static Single<MessageInternal> generateMPFMessageForDecision(String messageType,
                                                                         String messageService,
                                                                         MessageInternal messageInternal,
                                                                         TLObject payload) {


        return MessageUtils.getPayloadSchemaNameForMessageType(messageType)
                .map(payloadSchemaName -> {
                    MPFHeaderInternal mpfHeaderInternal = messageInternal.getMpfHeaderInternal();
                    mpfHeaderInternal.setPayloadSchemaName(payloadSchemaName);
                    mpfHeaderInternal.setInputMessageType(messageType);
                    var time = MessageUtils.getTimeNow();
                    mpfHeaderInternal.setPublishTime(time);
                    if (!mpfHeaderInternal.getMessageClass().equals(MPFMessageClass.END_MESSAGE_PROCESSING)) {
                        // for END_MESSAGE_PROCESSING, it has been set from the stack information
                        mpfHeaderInternal.setDestinationMessageService(messageService);
                    } else {
                        var history = messageInternal.getMpfContextInternal().getMpfHistoryInternal().getHistory();
                        var lastEntry = history.get(history.size() - 2);
                        lastEntry.setProcessTime(time - lastEntry.getConsumedTime());
                    }
                    messageInternal.setPayload(Json.encode(payload).orElseThrow(IllegalArgumentException::new));
                    return messageInternal;
                });
    }

    // Update history and push/pop stack if necessary
    private static MessageInternal updateMPFHeaderAndContext(MessageInternal messageInternal,
                                                             MPFMessageClass messageClass,
                                                             TLObject payload) {

        MPFContextInternal mpfContextInternal = messageInternal.getMpfContextInternal();
        MessageUtils.bumpUpMessageVersion(mpfContextInternal);
        MPFHeaderInternal mpfHeaderInternal = messageInternal.getMpfHeaderInternal();
        List<MPFStackEntryInternal> stack = mpfContextInternal.getMpfStackInternal().getStack();
        mpfHeaderInternal.setMessageClass(messageClass);
        // Push current information to stack if next step is activity request or sub message processing
        if (messageClass.equals(MPFMessageClass.REQUEST)
                || messageClass.equals(MPFMessageClass.START_MESSAGE_PROCESSING)) {

            int stackSequenceNumber = stack.size() + 1;
            MPFStackEntryInternal stackEntryInternal = new MPFStackEntryInternal();
            stackEntryInternal.setSequenceNumber(stackSequenceNumber);
            stackEntryInternal.setInputMessgeType(mpfHeaderInternal.getInputMessageType());
            stackEntryInternal.setMessageClass(mpfHeaderInternal.getMessageClass());
            stackEntryInternal.setReturnMessageService(mpfHeaderInternal.getDestinationMessageService());
            stack.add(stackEntryInternal);
        } else if (messageClass.equals(MPFMessageClass.END_MESSAGE_PROCESSING)) {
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
     * @param dnpMessageHeaderInternal      - dnp message header
     * @param messageType                   - message type
     * @param messageService                - message service
     * @param payload                       - payload
     * @return  a instance of MessageInternal for start processing message
     */
    public static Single<MessageInternal> createStartMessageInternal(DNPMessageHeaderInternal dnpMessageHeaderInternal,
                                                                     String messageType, String messageService,
                                                                     TLObject payload) {

        return MPFErrorHandlingUtil.validateStartMessageProcessingRequest(messageType, messageService, payload)
                .andThen(Single.fromCallable(() -> generateMessageProcessingId(messageService)))
                .flatMap(processingId -> generateMPFHeaderForDecision(messageType, messageService,
                        MPFMessageClass.START_MESSAGE_PROCESSING, processingId, payload))
                .map(mpfHeaderInternal -> {
                    MessageInternal messageInternal = new MessageInternal();
                    messageInternal.setMpfContextInternal(generateMPFContextForStartProcessing(mpfHeaderInternal));
                    messageInternal.setDnpMessageHeaderInternal(dnpMessageHeaderInternal);
                    messageInternal.setPayload(Json.encode(payload).get());
                    messageInternal.setMpfHeaderInternal(mpfHeaderInternal);
                    return messageInternal;
                });
    }

    private static String generateMessageProcessingId(String messageService) {
        return String.format("%s-%s-%s", messageService, "PROCESS", String.valueOf(Guid.type1()));
    }

    private static MPFContextInternal generateMPFContextForStartProcessing(MPFHeaderInternal mpfHeaderInternal) {
        MPFContextInternal mpfContextInternal = new MPFContextInternal();
        mpfContextInternal.setMessageProcessingId(mpfHeaderInternal.getMessageKeyId());
        mpfContextInternal.setMpfStackInternal(new MPFStackInternal());
        mpfContextInternal.setMpfHistoryInternal(new MPFHistoryInternal());
        return mpfContextInternal;
    }

    /**
     * Check wether a messageClass is for decider
     * @param messageClass  - message class
     * @return  whether is decider message class or not
     */
    public static boolean isDeciderMessageClass(MPFMessageClass messageClass) {
        if (MPFMessageClass.RESPONSE.equals(messageClass)
                || MPFMessageClass.END_MESSAGE_PROCESSING.equals(messageClass)
                || MPFMessageClass.ERR_RESPONSE.equals(messageClass)
                || MPFMessageClass.START_MESSAGE_PROCESSING.equals(messageClass)) {
            return true;
        } else {
            return false;
        }
    }

    /**
     * Function to handle Decider Message return
     * @return  - TLDeciderMessageReturnSuccess or the corresponding single error if its an error return
     */
    public static Function handleDeciderMessageReturn() {
        return deciderMessageReturn -> {
            if (deciderMessageReturn == null) {
                return Single.error(new MPFBadRequestException("Empty TLDeciderMessageReturn"));
            } else if (((TLDeciderMessageReturn) deciderMessageReturn).isError()) {
                TLMessageErrorResponse errorResponse
                        = ((TLDeciderMessageReturnError)deciderMessageReturn).getErrorResponse();
                return Single.error(MPFErrorHandlingUtil
                        .createDnpExceptionFromTLMessageErrorResponse((errorResponse)));
            } else {
                return Single.fromCallable(() -> (TLDeciderMessageReturnSuccess)deciderMessageReturn);
            }
        };
    }
}
