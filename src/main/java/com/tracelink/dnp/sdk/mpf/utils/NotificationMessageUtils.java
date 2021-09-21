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
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnError;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackInternal;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.common.util.Guid;
import io.reactivex.Single;
import io.reactivex.functions.Function;

import static com.tracelink.dnp.sdk.mpf.utils.ActivityMessageUtils.translatePayloadAct;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getTimeNow;

/**
 * Util class for notification message
 */
public class NotificationMessageUtils {


    /**
     * The method to create a MessageInternal instance for fact message
     *
     * @param dnpMessageHeaderInternal - dnp message header
     * @param messageType              - message type
     * @param payload                  - payload
     * @return a single of MessageInternal
     */
    public static Single<MessageInternal> createFactMessageInternal(DNPMessageHeaderInternal dnpMessageHeaderInternal,
                                                                    String messageType, TLObject payload) {

        return MPFErrorHandlingUtil.validatePublishFactRequest(messageType, payload)
                .andThen(createFactMessageInternalUnsafe(
                        dnpMessageHeaderInternal,
                        messageType,
                        Json.encode(payload).orElseThrow(IllegalArgumentException::new)));
    }

    /**
     * The method to create a MessageInternal instance for fact message
     * @param logger                   - contextlogger to log errors
     * @param dnpMessageHeaderInternal - dnp message header
     * @param messageType              - message type
     * @param payload                  - payload
     * @param translateClient          - translateClient
     * @return a single of MessageInternal
     */
    public static Single<MessageInternal> createFactMessageInternal(ContextLogger logger,
                                                                    DNPMessageHeaderInternal dnpMessageHeaderInternal,
                                                                    String messageType, TLObject payload,
                                                                    TranslateClient translateClient) {

        return MPFErrorHandlingUtil.validatePublishFactRequest(messageType, payload)
                .andThen(createFactMessageInternalUnsafe(
                        dnpMessageHeaderInternal,
                        messageType,
                        translatePayloadAct(Json.encode(payload)
                                .onFailure(error -> logger
                                        .error("Error occurred during createFactInternal "
                                                + "encoding of translated payload:", error))
                                .orElseThrow(IllegalArgumentException::new),translateClient)));
    }

    /**
     * The method to create a MessageInternal instance for fact message. This verison accepts an arbitrary string and
     * performs no validation on it at all. This is only intended for use in special cases like the Opus jumpbox, you
     * should probably use the safe version instead.
     *
     * @param dnpMessageHeaderInternal - dnp message header
     * @param messageType              - message type
     * @param payload                  - payload
     * @return a single of MessageInternal
     */
    public static Single<MessageInternal> createFactMessageInternalUnsafe(
            DNPMessageHeaderInternal dnpMessageHeaderInternal,
            String messageType,
            String payload) {

        return Single.fromCallable(() -> messageType)
                .flatMap(NotificationMessageUtils::generateMPFHeaderForFact)
                .map(mpfHeaderInternal -> {
                    MessageInternal messageInternal = new MessageInternal();
                    messageInternal.setMpfContextInternal(generateMPFContextForFact(messageType));
                    messageInternal.setDnpMessageHeaderInternal(dnpMessageHeaderInternal);
                    messageInternal.setPayload(payload);
                    messageInternal.setMpfHeaderInternal(mpfHeaderInternal);
                    return messageInternal;
                });
    }

    private static String generateFactMessageId(String messageType) {
        return String.format("%s-%s-%s", messageType, "FACT", String.valueOf(Guid.type1()));
    }

    static MPFContextInternal generateMPFContextForFact(String messageType) {

        MPFContextInternal mpfContextInternal = new MPFContextInternal();
        mpfContextInternal.setMessageProcessingId(generateFactMessageId(messageType));
        mpfContextInternal.setMpfHistoryInternal(new MPFHistoryInternal());
        mpfContextInternal.setMpfStackInternal(new MPFStackInternal());
        return mpfContextInternal;
    }

    static Single<MPFHeaderInternal> generateMPFHeaderForFact(String messageType) {

        return Single.just(messageType)
                .flatMap(MessageUtils::getPayloadSchemaNameForMessageType)
                .map(payloadSchemaName -> {
                    MPFHeaderInternal mpfHeaderInternal = new MPFHeaderInternal();
                    mpfHeaderInternal.setMessageClass(MPFMessageClass.FACT);
                    mpfHeaderInternal.setInputMessageType(messageType);
                    mpfHeaderInternal.setMessageKeyId(generateFactMessageId(messageType));
                    mpfHeaderInternal.setPayloadSchemaName(payloadSchemaName);
                    mpfHeaderInternal.setPublishTime(getTimeNow());
                    return mpfHeaderInternal;
                });
    }

    /**
     * Function to handle Notification handler message return
     *
     * @return - TLNotificationMessageReturnSuccess or the corresponding single error if its an error return
     */
    public static Function<TLNotificationMessageReturn,
            Single<TLNotificationMessageReturnSuccess>> handleNotificationMessageReturn() {
        return notificationMessageReturn -> {
            if (notificationMessageReturn == null) {
                return Single.error(new MPFBadRequestException("TLNotificationMessageReturn is empty"));
            } else if ((notificationMessageReturn).isError()) {
                TLMessageErrorResponse errorResponse
                        = ((TLNotificationMessageReturnError) notificationMessageReturn).getErrorResponse();
                return Single.error(MPFErrorHandlingUtil
                        .createDnpExceptionFromTLMessageErrorResponse((errorResponse)));
            } else {
                return Single.fromCallable(() -> (TLNotificationMessageReturnSuccess) notificationMessageReturn);
            }
        };
    }
}
