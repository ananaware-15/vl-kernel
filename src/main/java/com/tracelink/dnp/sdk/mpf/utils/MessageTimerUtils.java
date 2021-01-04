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
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnError;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.Data;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.MessageServiceManagerTimerMessagePayloadV1;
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

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getTimeNow;

/**
 * Util class for message timers
 */
public class MessageTimerUtils extends NotificationMessageUtils {
    private static final String MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE =
            "message-service-manager:submit-message-timer:v1";

    /**
     * The method to create a MessageInternal instance for message timer
     *
     * @param header             Internal request header
     * @param timerName          Name of the timer being submitted
     * @param messageType        Message type of the payload to send when timer expires
     * @param payload            Payload to send when timer expires
     * @param msUntilExecute     Time in ms until the timer executes
     * @param timerRecurInterval How long to wait after timer execution for timer to recur
     * @return a single of MessageInternal
     */
    public static Single<MessageInternal> createTimerMessageInternal(HeadersInternalRequestHeaderV2 header,
                                                                     String timerName, String messageType,
                                                                     TLObject payload,
                                                                     long msUntilExecute, long timerRecurInterval) {
        return MPFErrorHandlingUtil.validatePublishFactRequest(messageType, payload)
                .andThen(MessageTimerUtils.generateMPFHeaderForFact(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE))
                .map(mpfHeaderInternal -> {
                    MessageInternal messageInternal = new MessageInternal();
                    messageInternal.setMpfContextInternal(generateMPFContextForFact(messageType));
                    messageInternal.setDnpMessageHeaderInternal(MessageUtils.createDNPMessageHeader(header));
                    messageInternal.setPayload(
                            Json.encode(new MessageServiceManagerTimerMessagePayloadV1()
                                    .withData(new Data()
                                            .withTimerName(timerName)
                                            .withMessageType(messageType)
                                            .withPayload(Json.encode(payload).get())
                                            .withRunAtTime(System.currentTimeMillis() + msUntilExecute)
                                            .withIsRecurring(timerRecurInterval > 0)
                                            //TODO TLNK-23989 Uncomment this once data model is updated
                                            //.withTimerRecurringInterval(timerRecurInterval)
                                            //TODO Add in AuthZ token
                                            .withLicensePlate(header.getLicensePlate())
                                            .withLocalizationCode(header.getLocalizationCode())
                                    )
                            ).orElseThrow(IllegalArgumentException::new));
                    messageInternal.setMpfHeaderInternal(mpfHeaderInternal);
                    return messageInternal;
                });
    }
}
