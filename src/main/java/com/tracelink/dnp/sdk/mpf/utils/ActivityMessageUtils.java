/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.sdk.mpf.message.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackEntryInternal;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;

import java.util.Comparator;
import java.util.List;

/**
 * Util class for activity message
 */
public class ActivityMessageUtils {

    /**
     * The method to create a new MessageInternal instance according to the previous MessageInternal
     * and the TLActivityMessageReturnSuccess
     * @param preMessageInternal    - the previous MessageInternal instance
     * @param successMsg            - TLActivityMessageReturnSuccess
     * @return  a new MessageInternal instance
     */
    public static Single<MessageInternal> createActivityMessageInternal(MessageInternal preMessageInternal,
                                                                        TLActivityMessageReturnSuccess successMsg) {
        //TODO Null check and messageType/messageService config check
        return updateMPFContextForHistory(preMessageInternal)
                .flatMap(messageInternal ->
                        generateMPFHeaderForActivity(messageInternal, successMsg.getMessageType()))
                .map(mpfHeaderInternal -> {
                    MessageInternal messageInternal = new MessageInternal();
                    messageInternal.setMpfHeaderInternal(mpfHeaderInternal);
                    messageInternal.setDnpMessageHeaderInternal(preMessageInternal.getDnpMessageHeaderInternal());
                    messageInternal.setPayload(Json.encode(successMsg.getResponsePayload())
                            .orElseThrow(IllegalArgumentException::new));
                    messageInternal.setMpfContextInternal(preMessageInternal.getMpfContextInternal());
                    return messageInternal;
                });
    }

    /**
     * Update the history section for MessageInternal
     * @param messageInternal   - MessageInternal
     * @return  - the same MessageInternal instance with a updated history section
     */
    private static Single<MessageInternal> updateMPFContextForHistory(MessageInternal messageInternal) {
        MPFContextInternal mpfContextInternal = messageInternal.getMpfContextInternal();
        MPFHistoryInternal historyInternal = mpfContextInternal.getMpfHistoryInternal();
        //Update history
        MPFHeaderInternal mpfHeaderInternal = messageInternal.getMpfHeaderInternal();
        int historySequenceNumber = historyInternal.getHistory().size() + 1;
        //TODO Update all the timestamp
        MPFHistoryEntryInternal historyEntryInternal = new MPFHistoryEntryInternal();
        historyEntryInternal.setSequenceNumber(historySequenceNumber);
        historyEntryInternal.setMpfHeader(mpfHeaderInternal);
        historyInternal.getHistory().add(historyEntryInternal);
        return Single.just(messageInternal);
    }

    /**
     * The method to create MPF header from activity return
     * @param messageInternal   - MessageInternal
     * @param messageType       - message type
     * @return  Single of a new MPFHeaderInternal object
     */
    private static Single<MPFHeaderInternal> generateMPFHeaderForActivity(MessageInternal messageInternal,
                                                                          String messageType) {
        MPFContextInternal mpfContextInternal = messageInternal.getMpfContextInternal();
        // Pop the latest entry from stack for the caller
        List<MPFStackEntryInternal> stack = mpfContextInternal.getMpfStackInternal().getStack();
        stack.sort(Comparator.comparingInt(MPFStackEntryInternal::getSequenceNumber));
        MPFStackEntryInternal latestEntry = stack.remove(stack.size() - 1);

        MPFHeaderInternal oldHeader = messageInternal.getMpfHeaderInternal();
        return MessageUtils.getPayloadSchemaNameForMessageType(messageType)
                .map(payloadSchema -> {
                    MPFHeaderInternal mpfHeaderInternal = new MPFHeaderInternal();
                    mpfHeaderInternal.setPayloadSchemaName(payloadSchema);
                    mpfHeaderInternal.setMessageKeyId(oldHeader.getMessageKeyId());
                    mpfHeaderInternal.setDestinationMessageService(latestEntry.getReturnMessageService());
                    mpfHeaderInternal.setInputMessageType(messageType);
                    mpfHeaderInternal.setMessageClass(MPFMessageClass.RESPONSE);
                    return mpfHeaderInternal;
                });
    }
}
