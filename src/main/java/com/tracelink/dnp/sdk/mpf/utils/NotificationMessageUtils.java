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
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackInternal;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getTimeNow;

/**
 * Util class for notification message
 */
public class NotificationMessageUtils {


    /**
     * The method to create a MessageInternal instance for fact message
     * @param dnpMessageHeaderInternal      - dnp message header
     * @param messageType                   - message type
     * @param payload                       - payload
     * @return  a single of MessageInternal
     */
    public static Single<MessageInternal> createFactMessageInternal(DNPMessageHeaderInternal dnpMessageHeaderInternal,
                                                                    String messageType, TLObject payload) {
        //TODO Null check and messageType config check
        return Single.just(messageType)
                .flatMap(NotificationMessageUtils::generateMPFHeaderForFact)
                .map(mpfHeaderInternal -> {
                    MessageInternal messageInternal = new MessageInternal();
                    messageInternal.setMpfContextInternal(generateMPFContextForFact(messageType));
                    messageInternal.setDnpMessageHeaderInternal(dnpMessageHeaderInternal);
                    messageInternal.setPayload(Json.encode(payload).orElseThrow(IllegalArgumentException::new));
                    messageInternal.setMpfHeaderInternal(mpfHeaderInternal);
                    return messageInternal;
                });
    }

    private static String generateFactMessageId(String messageType) {
        return String.format("%s-%s-%s", messageType, "FACT", String.valueOf(System.currentTimeMillis()));
    }

    private static MPFContextInternal generateMPFContextForFact(String messageType) {

        MPFContextInternal mpfContextInternal = new MPFContextInternal();
        mpfContextInternal.setMessageProcessingId(generateFactMessageId(messageType));
        mpfContextInternal.setMpfHistoryInternal(new MPFHistoryInternal());
        mpfContextInternal.setMpfStackInternal(new MPFStackInternal());
        return mpfContextInternal;
    }

    private static Single<MPFHeaderInternal> generateMPFHeaderForFact(String messageType) {

        return Single.just(messageType)
                .flatMap(MessageUtils::getPayloadSchemaNameForMessageType)
                .map(payloadSchemaName -> {
                    MPFHeaderInternal mpfHeaderInternal = new MPFHeaderInternal();
                    mpfHeaderInternal.setMessageClass(MPFMessageClass.FACT);
                    mpfHeaderInternal.setInputMessageType(messageType);
                    mpfHeaderInternal.setMessageKeyId(generateFactMessageId(messageType));
                    mpfHeaderInternal.setPayloadSchemaName(payloadSchemaName);
                    var time = getTimeNow();
                    System.out.println("notification pubTime: " + time);
                    mpfHeaderInternal.setPublishTime(time);
                    return mpfHeaderInternal;
                });
    }
}
