/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.Data;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.MessageServiceManagerTimerMessagePayloadV1;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.utils.parser.Json;

import io.reactivex.Single;

/**
 * Util class for message timers
 */
public class MessageTimerUtils extends NotificationMessageUtils {
    public static final String MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE =
            "message-service-manager:submit-message-timer:v1";
    public static final String MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V2_TYPE =
            "message-service-manager:submit-message-timer:v2";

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
        return MPFErrorHandlingUtil
                .validateSubmitMessageTimerRequest(messageType, timerName, payload, msUntilExecute)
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
                                            .withTimerRecurringInterval(timerRecurInterval)
                                            .withAuthZToken(header.getContext().getAuthzToken())
                                            .withLicensePlate(header.getLicensePlate())
                                            .withLocalizationCode(header.getLocalizationCode())
                                            .withProcessNetworkIdentifier(header.getProcessNetworkId())
                                            .withContextualOwner(header.getContextualOwner())
                                            .withOwnerIdentifier(header.getContext().getOwnerId())
                                            .withStack(Json.encode(header.getStack()).orElse(""))
                                    )
                            ).orElseThrow(IllegalArgumentException::new));
                    messageInternal.setMpfHeaderInternal(mpfHeaderInternal);
                    return messageInternal;
                });
    }

//    /**
//     * The method to create a MessageInternal instance for message timer
//     *
//     * @param header             Internal request header
//     * @param timerName          Name of the timer being submitted
//     * @param messageType        Message type of the payload to send when timer expires
//     * @param messageService     Message Service of the payload to send when the timer expires
//     * @param payload            Payload to send when timer expires
//     * @param msUntilExecute     Time in ms until the timer executes
//     * @param timerRecurInterval How long to wait after timer execution for timer to recur
//     * @return a single of MessageInternal
//     */
//    public static Single<Message> createTimerMessageInternalRequest(HeadersInternalRequestHeaderV2 header,
//                                                                    String timerName, String messageType,
//                                                                    String messageService, TLObject payload,
//                                                                    long msUntilExecute,
//                                                                    long timerRecurInterval) {
//        return MPFErrorHandlingUtil
//                .validateSubmitMessageTimerRequest(messageType, timerName, payload, msUntilExecute)
//                .andThen(MessageTimerUtils.generateMPFHeaderForFact(
//                MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE))
//                .map(mpfHeaderInternal -> {
//                    Message messageInternal = MessageUtils.createMessage()
//                    messageInternal.setMpfContextInternal(generateMPFContextForFact(messageType));
//                    messageInternal.setDnpMessageHeaderInternal(MessageUtils.createDNPMessageHeader(header));
//                    messageInternal.setPayload(
//                            Json.encode(new MessageServiceManagerTimerMessagePayloadV1()
//                                    .withData(new Data()
//                                            .withTimerName(timerName)
//                                            .withMessageType(messageType)
//                                            .withPayload(Json.encode(payload).get())
//                                            .withRunAtTime(System.currentTimeMillis() + msUntilExecute)
//                                            .withIsRecurring(timerRecurInterval > 0)
//                                            .withTimerRecurringInterval(timerRecurInterval)
//                                            .withAuthZToken(header.getContext().getAuthzToken())
//                                            .withLicensePlate(header.getLicensePlate())
//                                            .withLocalizationCode(header.getLocalizationCode())
//                                            .withProcessNetworkIdentifier(header.getProcessNetworkId())
//                                            .withContextualOwner(header.getContextualOwner())
//                                            .withOwnerIdentifier(header.getContext().getOwnerId())
//                                            .withStack(Json.encode(header.getStack()).orElse(""))
//                                    )
//                            ).orElseThrow(IllegalArgumentException::new));
//                    messageInternal.setMpfHeaderInternal(mpfHeaderInternal);
//                    return messageInternal;
//                });
//    }
}
