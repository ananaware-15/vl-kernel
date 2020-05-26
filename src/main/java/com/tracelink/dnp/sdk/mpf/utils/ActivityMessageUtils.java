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
import com.tracelink.dnp.sdk.mpf.message.MPFMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackInternal;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;

import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

public class ActivityMessageUtils {
    //TODO Null check and messageType/messageService config check
    public static Single<MPFMessageInternal> createActivityMessageInternal(MPFMessageInternal preMpfMessageInternal,
                                                                           TLActivityMessageReturnSuccess activityMessage) {

        return updateMPFContextForHistory(preMpfMessageInternal)
                .flatMap(messageInternal -> generateMPFHeaderForActivity(messageInternal, activityMessage.getMessageType()))
                .map(mpfHeaderInternal -> {
                    MPFMessageInternal mpfMessageInternal = new MPFMessageInternal();
                    mpfMessageInternal.setMpfHeaderInternal(mpfHeaderInternal);
                    mpfMessageInternal.setDnpMessageHeaderInternal(preMpfMessageInternal.getDnpMessageHeaderInternal());
                    mpfMessageInternal.setPayload(Json.encode(activityMessage.getResponsePayload()).orElseThrow(IllegalArgumentException::new));
                    mpfMessageInternal.setMpfContextInternal(preMpfMessageInternal.getMpfContextInternal());
                    return mpfMessageInternal;
                });
    }

    private static Single<MPFMessageInternal> updateMPFContextForHistory(MPFMessageInternal mpfMessageInternal){
        MPFContextInternal mpfContextInternal = mpfMessageInternal.getMpfContextInternal();
        MPFHistoryInternal historyInternal = mpfContextInternal.getMpfHistoryInternal();
        //Update history
        MPFHeaderInternal mpfHeaderInternal = mpfMessageInternal.getMpfHeaderInternal();
        int historySequenceNumber = historyInternal.getHistory().size() + 1;
        //TODO Update all the timestamp
        MPFHistoryEntryInternal historyEntryInternal = new MPFHistoryEntryInternal();
        historyEntryInternal.setSequenceNumber(historySequenceNumber);
        historyEntryInternal.setMpfHeader(mpfHeaderInternal);
        historyInternal.getHistory().add(historyEntryInternal);
        return Single.just(mpfMessageInternal);
    }

    private static Single<MPFHeaderInternal> generateMPFHeaderForActivity(MPFMessageInternal mpfMessageInternal, String messageType) {
        MPFContextInternal mpfContextInternal = mpfMessageInternal.getMpfContextInternal();
        // Pop the latest entry from stack for the caller
        List<MPFStackEntryInternal> stack = mpfContextInternal.getMpfStackInternal().getStack();
        stack.sort(Comparator.comparingInt(MPFStackEntryInternal::getSequenceNumber));
        MPFStackEntryInternal latestEntry = stack.remove(stack.size() - 1);

        MPFHeaderInternal oldHeader = mpfMessageInternal.getMpfHeaderInternal();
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
