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
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.Data;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.MessageServiceManagerTimerMessagePayloadV1;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.lang.ref.WeakReference;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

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
                                            .withHeaderStack(Json.encode(header.getStack()).orElse(""))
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
     * @param timerName                 -name of timer
     * @param msUntilExecute            -milliseconds until timer should execute
     * @param translateClient           -translateClient
     * @param disableTranslate          -boolean for disabling translate
     * @param defaultLogger             -logger to use
     * @param recurInterval             -interval for timer to recur
     * @param recurIntervalType         -type of interval
     * @param messageOptions            -the message options
     * @return  New Fact Timer with a request payload.
     */
    public static Single<Message> createTimer(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                              String payload, String messageType,
                                              String messageService, String timerName,
                                              long msUntilExecute,
                                              TranslateClient translateClient,
                                              boolean disableTranslate, ContextLogger defaultLogger,
                                              int recurInterval, TimeUnit recurIntervalType,
                                              MessageOptions messageOptions) {
        HeadersInternalRequestHeaderV2 header = mpfIntermediateMessage.getUpdatedHeader();
        Message message = mpfIntermediateMessage.getMessage();
        Integer maxRetryCount = message.getRetrialConfiguration() != null
                ? message.getRetrialConfiguration().getMaxRetryCount()
                : EnvironmentUtils.getDefaultParkMessageMaxRetryCount();
        Long parkBackOffInSeconds = message.getRetrialConfiguration() != null
                ? message.getRetrialConfiguration().getParkBackOffInSeconds()
                : EnvironmentUtils.getDefaultParkMessageBackoffSeconds();

        String processNetworkId = header.getProcessNetworkId();

        // Use header overrides
        if (messageOptions != null && messageOptions.getHeadersOverride() != null) {
            processNetworkId = messageOptions.getHeadersOverride().getProcessNetworkId();
        }
        String finalProcessNetworkId = processNetworkId;
        return MessageTimerUtils
                .validateTimer(PAUSE_TIMER_NAME + timerName, msUntilExecute)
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
                                                + msUntilExecute)
                                        .withIsRecurring(recurIntervalType != null)
                                        .withTimerRecurringInterval(recurIntervalType != null
                                                ? recurIntervalType.toMillis(recurInterval) : 0L)
                                        .withAuthZToken(header.getContext().getAuthzToken())
                                        .withLicensePlate(header.getLicensePlate())
                                        .withLocalizationCode(header.getLocalizationCode())
                                        .withProcessNetworkIdentifier(finalProcessNetworkId)
                                        .withContextualOwner(header.getContextualOwner())
                                        .withOwnerIdentifier(header.getContext().getOwnerId())
                                        .withStack(Json.encode(RequestMessageUtils
                                                .getUpdatedStackForRequestMessage(mpfIntermediateMessage)).orElse(""))
                                        .withHeaderStack(Json.encode(header.getStack()).orElse(""))
                                        .withCurrentRetryCount(message.getCurrentRetryCount())
                                        .withMaxRetryCount(maxRetryCount)
                                        .withParkBackOffInSeconds(parkBackOffInSeconds)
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
                                                timerMessage.getMessageType(),
                                                timerMessage.getMessageService(), timerMessage.getTimerName(),
                                                timerMessage.getMsUntilExecute(),
                                                translateClient, disableTranslate,
                                                defaultLogger, timerMessage.getRecurInterval(),
                                                timerMessage.getRecurIntervalType(),
                                                timerMessage.getMessageOptions())))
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
