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
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.Data;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.MessageServiceManagerTimerMessagePayloadV1;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.parser.Json;

import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.reactivex.Single;

/**
 * Util class for message timers
 */
public class MessageTimerUtils extends NotificationMessageUtils {
    public static final String MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE =
            "message-service-manager:submit-message-timer:v1";
    public static final String MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V2_TYPE =
            "message-service-manager:submit-message-timer:v2";
    private static final String PAUSE_TIMER_NAME = "pauseDurationTimer-";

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

    /**
     * Creates a timer message for a request or fact to be replayed.
     *
     * @param mpfIntermediateMessage    -intermediate message
     * @param payload                   -payload of message
     * @param messageType               -messageType of message
     * @param messageService            -messageService of message
     * @param messageProcessingId       -messagesProcessingId of request
     * @param deciderReturn             -deciderReturn response
     * @param translateClient           -translateClient
     * @param disableTranslate          -boolean for disabling translate
     * @param defaultLogger             -logger to use
     * @return  New Fact Timer with a request payload.
     */
    public static Single<Message> createErrorRetryTimer(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                        String payload, String messageType,
                                                        String messageService, String messageProcessingId,
                                                        TLDeciderReturnV2 deciderReturn,
                                                        TranslateClient translateClient,
                                                        boolean disableTranslate, ContextLogger defaultLogger) {
        HeadersInternalRequestHeaderV2 header = mpfIntermediateMessage.getUpdatedHeader();
        // This regex will get all the characters after the first colon
        // For example mpf-test:negative-decider-messageService-PROCESS-14b4fed0-e280-11ec-8b73-3763639a2dd2
        // the "mpf-test:" will be trimmed since colons are illegal characters for timer names
        Pattern pattern = Pattern.compile("^.*:(.*)");
        Matcher matcher = pattern.matcher(messageProcessingId);
        String timerName;
        if (matcher.find()) {
            timerName = matcher.group(1);
        } else {
            timerName = DnpUtils.uuid();
        }
        return MPFErrorHandlingUtil
                .validateTimer(PAUSE_TIMER_NAME + timerName, deciderReturn.getPauseDuration())
                .andThen(MessageTimerUtils.generateMPFHeaderForFact(
                        MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V2_TYPE))
                .flatMap(mpfHeaderInternal -> NotificationMessageUtils.createFactMessage(
                        defaultLogger,
                        MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V2_TYPE,
                        new MessageServiceManagerTimerMessagePayloadV1()
                                .withData(new Data()
                                        .withTimerName(PAUSE_TIMER_NAME + timerName)
                                        .withMessageType(messageType)
                                        .withMessageService(messageService)
                                        .withPayload(payload)
                                        .withRunAtTime(System.currentTimeMillis()
                                                + (deciderReturn.getPauseDuration() * 1000))
                                        .withIsRecurring(false)
                                        .withTimerRecurringInterval(0L)
                                        .withAuthZToken(header.getContext().getAuthzToken())
                                        .withLicensePlate(header.getLicensePlate())
                                        .withLocalizationCode(header.getLocalizationCode())
                                        .withProcessNetworkIdentifier(header.getProcessNetworkId())
                                        .withContextualOwner(header.getContextualOwner())
                                        .withOwnerIdentifier(header.getContext().getOwnerId())
                                        .withStack(Json.encode(header.getStack()).orElse(""))
                                ),
                        mpfIntermediateMessage.getUpdatedHeader(),
                        disableTranslate ? Optional.empty() : Optional.of(translateClient)));
    }

    /**
     * Creates a timer message for a request or fact to be replayed.
     *
     * @param mpfIntermediateMessage    -intermediate message
     * @param payload                   -payload of message
     * @param messageType               -messageType of message
     * @param messageProcessingId       -messagesProcessingId of request
     * @param translateClient           -translateClient
     * @param disableTranslate          -boolean for disabling translate
     * @param defaultLogger             -logger to use
     * @param msUntilExecute            - time in ms to execute after by timer manager
     * @param timerName                 - Name of the timer
     * @return  New Fact Timer with a request payload.
     */
    public static Single<Message> createTimer(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                        String payload, String messageType,
                                                        String timerName,
                                                        String messageProcessingId,
                                                        long msUntilExecute,
                                                        TranslateClient translateClient,
                                                        boolean disableTranslate, ContextLogger defaultLogger) {
        HeadersInternalRequestHeaderV2 header = mpfIntermediateMessage.getUpdatedHeader();
        return MPFErrorHandlingUtil
                .validateTimer(timerName, msUntilExecute)
                .andThen(MessageTimerUtils.generateMPFHeaderForFact(
                        MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V2_TYPE))
                .flatMap(mpfHeaderInternal -> NotificationMessageUtils.createFactMessage(
                        defaultLogger,
                        MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V2_TYPE,
                        new MessageServiceManagerTimerMessagePayloadV1()
                                .withData(new Data()
                                        .withTimerName(timerName)
                                        .withMessageType(messageType)
                                        .withPayload(payload)
                                        .withRunAtTime(System.currentTimeMillis()
                                                + (msUntilExecute))
                                        .withIsRecurring(false)
                                        .withTimerRecurringInterval(0L)
                                        .withAuthZToken(header.getContext().getAuthzToken())
                                        .withLicensePlate(header.getLicensePlate())
                                        .withLocalizationCode(header.getLocalizationCode())
                                        .withProcessNetworkIdentifier(header.getProcessNetworkId())
                                        .withContextualOwner(header.getContextualOwner())
                                        .withOwnerIdentifier(header.getContext().getOwnerId())
                                        .withStack(Json.encode(header.getStack()).orElse(""))
                                ),
                        mpfIntermediateMessage.getUpdatedHeader(),
                        disableTranslate ? Optional.empty() : Optional.of(translateClient)));
    }
}
