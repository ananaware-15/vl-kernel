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
import com.tracelink.dnp.api.messages.TLActivityRequestMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLEndProcessingMessage;
import com.tracelink.dnp.api.messages.TLStartProcessingMessage;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackInternal;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.ImmutablePair;

import java.util.Comparator;
import java.util.List;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getTimeNow;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.updateMPFContextForHistory;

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
        //TODO Null check and messageType/messageService config check
        String messageType = deciderMessage.getMessageType();
        String messageService = deciderMessage.getMessageService();
        TLObject payload = deciderMessage.getPayload();

        return Single.just(updateMPFContextForHistory(preMessageInternal))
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
                throw new IllegalArgumentException("Invalid class type for TLDeciderMessage");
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
                    mpfHeaderInternal.setPublishTime(getTimeNow());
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
                    var time = getTimeNow();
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
                return updateMPFContextForHistory(messageInternal);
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
        //TODO Null check and messageType/messageService config check
        return Single.just(generateMessageProcessingId(messageService))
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
        return String.format("%s-%s-%s", messageService, "PROCESS", String.valueOf(System.currentTimeMillis()));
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
}
