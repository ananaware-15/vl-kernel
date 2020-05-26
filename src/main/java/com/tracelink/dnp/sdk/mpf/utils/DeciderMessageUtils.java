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
import com.tracelink.dnp.sdk.mpf.message.MPFMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackInternal;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Comparator;
import java.util.List;

public class DeciderMessageUtils {

    //TODO Null check and messageType/messageService config check
    public static Single<MPFMessageInternal> createDecisionMessageInternal(MPFMessageInternal preMpfMessageInternal, TLDeciderMessage deciderMessage) {
        String messageType = deciderMessage.getMessageType();
        String messageService = deciderMessage.getMessageService();
        TLObject payload = deciderMessage.getPayload();

        return Single.just(updateMPFContextForHistory(preMpfMessageInternal))
                .zipWith(getMessageClassFromReturn(deciderMessage), (mpfMessageInternal, messageClass)
                        -> updateMPFHeaderAndContext(mpfMessageInternal, messageClass))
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

    private static Single<MPFHeaderInternal> generateMPFHeaderForDecision(String messageType, String messageService,
                                                                          MPFMessageClass messageClass, String messageKeyId) {


        return MessageUtils.getPayloadSchemaNameForMessageType(messageType)
                .map(payloadSchemaName -> {
                    MPFHeaderInternal mpfHeaderInternal = new MPFHeaderInternal();
                    mpfHeaderInternal.setPayloadSchemaName(payloadSchemaName);
                    mpfHeaderInternal.setMessageKeyId(messageKeyId);
                    mpfHeaderInternal.setDestinationMessageService(messageService);
                    mpfHeaderInternal.setInputMessageType(messageType);
                    mpfHeaderInternal.setMessageClass(messageClass);
                    return mpfHeaderInternal;
                });
    }

    private static Single<MPFMessageInternal> generateMPFMessageForDecision(String messageType, String messageService, MPFMessageInternal mpfMessageInternal, TLObject payload) {


        return MessageUtils.getPayloadSchemaNameForMessageType(messageType)
                .map(payloadSchemaName -> {
                    MPFHeaderInternal mpfHeaderInternal = mpfMessageInternal.getMpfHeaderInternal();
                    mpfHeaderInternal.setPayloadSchemaName(payloadSchemaName);
                    mpfHeaderInternal.setInputMessageType(messageType);
                    if (!mpfHeaderInternal.getMessageClass().equals(MPFMessageClass.END_MESSAGE_PROCESSING)) {
                        // for END_MESSAGE_PROCESSING, it has been set from the stack information
                        mpfHeaderInternal.setDestinationMessageService(messageService);
                    }
                    mpfMessageInternal.setPayload(Json.encode(payload).orElseThrow(IllegalArgumentException::new));
                    return mpfMessageInternal;
                });
    }

    private static MPFMessageInternal updateMPFContextForHistory(MPFMessageInternal mpfMessageInternal) {
        MPFContextInternal mpfContextInternal = mpfMessageInternal.getMpfContextInternal();
        MPFHistoryInternal historyInternal = mpfContextInternal.getMpfHistoryInternal();
        //Update history
        MPFHeaderInternal mpfHeaderInternal = mpfMessageInternal.getMpfHeaderInternal();
        int historySequenceNumber = historyInternal.getHistory().size() + 1;
        //TODO Update all the timestamp
        MPFHistoryEntryInternal historyEntryInternal = new MPFHistoryEntryInternal();
        historyEntryInternal.setSequenceNumber(historySequenceNumber);
        historyEntryInternal.setMpfHeader(mpfHeaderInternal.clone());
        historyInternal.getHistory().add(historyEntryInternal);
        return mpfMessageInternal;
    }

    // Update history and push/pop stack if necessary
    private static MPFMessageInternal updateMPFHeaderAndContext(MPFMessageInternal mpfMessageInternal, MPFMessageClass messageClass) {

        MPFContextInternal mpfContextInternal = mpfMessageInternal.getMpfContextInternal();
        MPFHeaderInternal mpfHeaderInternal = mpfMessageInternal.getMpfHeaderInternal();
        List<MPFStackEntryInternal> stack = mpfContextInternal.getMpfStackInternal().getStack();
        mpfHeaderInternal.setMessageClass(messageClass);
        // Push current information to stack if next step is activity request or sub message processing
        if (messageClass.equals(MPFMessageClass.REQUEST) || messageClass.equals(MPFMessageClass.START_MESSAGE_PROCESSING)) {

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
                return updateMPFContextForHistory(mpfMessageInternal);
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
        return mpfMessageInternal;
    }

    //TODO Null check and messageType/messageService config check
    public static Single<MPFMessageInternal> createStartMessageInternal(DNPMessageHeaderInternal dnpMessageHeaderInternal,
                                                                        String messageType, String messageService, TLObject payload) {
        return Single.just(generateMessageProcessingId(messageService))
                .flatMap(processingId -> generateMPFHeaderForDecision(messageType, messageService,
                        MPFMessageClass.START_MESSAGE_PROCESSING, processingId))
                .map(mpfHeaderInternal -> {
                    MPFMessageInternal mpfMessageInternal = new MPFMessageInternal();
                    mpfMessageInternal.setMpfContextInternal(generateMPFContextForStartProcessing(mpfHeaderInternal));
                    mpfMessageInternal.setDnpMessageHeaderInternal(dnpMessageHeaderInternal);
                    mpfMessageInternal.setPayload(Json.encode(payload).orElseThrow(IllegalArgumentException::new));
                    mpfMessageInternal.setMpfHeaderInternal(mpfHeaderInternal);
                    return mpfMessageInternal;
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
}
