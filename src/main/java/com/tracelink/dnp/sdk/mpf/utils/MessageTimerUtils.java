/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.Data;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.MessageServiceManagerTimerMessagePayloadV1;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.parser.Json;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

/**
 * Util class for message timers
 */
public class MessageTimerUtils extends NotificationMessageUtils {
    public static final String MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE =
            "message-service-manager:submit-message-timer:v1";
    public static final String MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V2_TYPE =
            "message-service-manager:submit-message-timer:v2";
    private static final String PAUSE_TIMER_NAME = "pauseDurationTimer-";
    private static final String TIMER_NAME_PATTERN = "^[a-zA-Z0-9_\\-]+$";
    private static final long LONG_ONE = 1L;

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
        return MessageTimerUtils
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
     * @param translateClient           -translateClient
     * @param disableTranslate          -boolean for disabling translate
     * @param defaultLogger             -logger to use
     * @param msUntilExecute            - time in ms to execute after by timer manager
     * @param timerName                 - Name of the timer
     * @param recurInterval             - Scalar time between sensing recurring timers
     * @param recurIntervalType         - Unit of time for scalar recur time
     * @param isRecurrent               - if this timer is recurrent one
     * @return  New Fact Timer with a request payload.
     */
    public static Single<Message> createTimer(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                              String payload, String messageType,
                                              String timerName,
                                              long msUntilExecute,
                                              TranslateClient translateClient,
                                              boolean disableTranslate, ContextLogger defaultLogger,
                                              int recurInterval, TimeUnit recurIntervalType,
                                              boolean  isRecurrent) {

        HeadersInternalRequestHeaderV2 header = mpfIntermediateMessage.getUpdatedHeader();
        return MessageTimerUtils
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
                                        .withAuthZToken(header.getContext().getAuthzToken())
                                        .withLicensePlate(header.getLicensePlate())
                                        .withLocalizationCode(header.getLocalizationCode())
                                        .withProcessNetworkIdentifier(header.getProcessNetworkId())
                                        .withContextualOwner(header.getContextualOwner())
                                        .withOwnerIdentifier(header.getContext().getOwnerId())
                                        .withIsRecurring(isRecurrent)
                                        .withTimerRecurringInterval(isRecurrent
                                                ? recurIntervalType.toMillis(recurInterval) : 0L)
                                        .withStack(Json.encode(header.getStack()).orElse(""))

                                ),
                        mpfIntermediateMessage.getUpdatedHeader(),
                        disableTranslate ? Optional.empty() : Optional.of(translateClient)));
    }

    /**
     * This method validates the timerList in the response
     * and returns a Single of list created from timer facts
     * @param translatedClient       - translated mpfIntermediateMessage
     * @param timerMessages          - List of TimerMessages
     * @param mpfIntermediateMessage - MPF intermediate message
     * @param disableTranslate       - whether tran
     * @param defaultLogger          - whether the translated client in null
     * @return                       - Single list of timer messages
     */
    public static Single<List<Message>> validateAndCreateTimerMessages(Single<TranslateClient> translatedClient,
                                                                       List<TLTimerMessageV2> timerMessages,
                                                                       MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                                       boolean disableTranslate,
                                                                       ContextLogger defaultLogger) {
        Set<String> duplicateName = new HashSet<>();
        return translatedClient
                .flatMap(translateClient -> Single.just(timerMessages)
                        .flatMapObservable(Observable::fromIterable)
                        .flatMapSingle(timerMessage ->
                                MessageTimerUtils.validateTimerComplete(
                                        timerMessage.getRecurInterval(), timerMessage.getRecurIntervalType(),
                                        timerMessage.getRecurIntervalType() != null,
                                        timerMessage.getTimerName(), defaultLogger, duplicateName
                                ).andThen(Single.defer(() ->
                                        MessageTimerUtils.createTimer(mpfIntermediateMessage,
                                                Json.encode(timerMessage.getPayload()).get(),
                                                timerMessage.getMessageType(), timerMessage.getTimerName(),
                                                timerMessage.getMsUntilExecute(),
                                                translateClient, disableTranslate,
                                                defaultLogger, timerMessage.getRecurInterval(),
                                                timerMessage.getRecurIntervalType(),
                                                timerMessage.getRecurIntervalType() != null)))
                        ).doOnComplete(() -> MessageTimerUtils.cleanSet(duplicateName))
                        .toList());
    }

    /**
     * Validates the properties to construct recurrent timer
     *
     * @param recurInterval             - Scalar time between sensing recurring timers
     * @param recurIntervalType         - Unit of time for scalar recur time
     * @param isRecurring               - If this timer is recurrent one
     * @param timerName                 - Name of the timer being processed
     * @param logger                    - Context logger
     * @param duplicateName             - Set to identify duplicates
     * @return                          - Completable presenting an error if present
     */
    public static Completable validateTimerComplete(int recurInterval, TimeUnit recurIntervalType ,
                                                     boolean  isRecurring, String timerName,
                                                     ContextLogger logger,
                                                     Set<String> duplicateName) {

        if (!duplicateName.add(timerName)) {
            logger.warn(
                    String.format(timerName + " repeated for timers, timers with"
                            + " same name will get overridden! \n"
                            + "Assign different names to timer to avoid this behavior"));
        }
        WeakReference<List<TimeUnit>> intervalTypeList = new WeakReference<>(
                Arrays.asList(TimeUnit.DAYS, TimeUnit.MINUTES, TimeUnit.HOURS));
        if (isRecurring && !(intervalTypeList.get().contains(recurIntervalType))) {
            return Completable.error(new MPFBadRequestException("Message Timer recur interval type"
                    + " only supports days, hours and minutes."));
        } else if (isRecurring && recurInterval < 1) {
            return Completable.error(new MPFBadRequestException(
                    "Message Timer recur interval cannot be less than 1."));

        }
        return Completable.complete();
    }

    /**
     * Validates timer name and delay values.
     *
     * @param timerName      name to validate
     * @param msUntilExecute time to validate
     * @return Completable
     */
    public static Completable validateTimer(String timerName, long msUntilExecute) {

        return Completable.fromAction(() -> {
            if (StringUtils.isBlank(timerName)) {
                throw new MPFBadRequestException("Timer name cannot be empty");

            } else if (!timerName.matches(TIMER_NAME_PATTERN)) {
                throw new MPFBadRequestException("Timer name has invalid characters, "
                        + "contains a character other than ASCII alphanumerics, '_' and '-'");

            } else if (msUntilExecute < LONG_ONE) {
                throw new MPFBadRequestException("msUntilExecute must be greater than 0");
            }
        });
    }

    /**
     * A method to clear the thread-local storage
     * @param duplicateName   - Set to identify duplicates
     */
    public static void cleanSet(Set<String> duplicateName) {
        if (duplicateName != null) {
            duplicateName.clear();
        }
    }

}
