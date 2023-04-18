/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.TLMessageFlowState;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.Data;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.MessageServiceManagerTimerMessagePayloadV1;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv2.MessageFlowStatusTypeDefinition;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv2.MessageServiceManagerTimerMessagePayloadV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Util class for message timers
 */
public class MessageTimerUtils extends NotificationMessageUtils {
    public static final String MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V2_TYPE =
            "message-service-manager:submit-message-timer:v2";
    public static final String MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V3_TYPE =
            "message-service-manager:submit-message-timer:v3";
    private static final String PAUSE_TIMER_NAME = "pauseDurationTimer-";
    private static final String TIMER_NAME_PATTERN = "^[a-zA-Z0-9_\\-]+$";
    private static final long LONG_ONE = 1L;

    /**
     * The method to create a Message instance for message timer
     *
     * @param header             Internal request header
     * @param timerName          Name of the timer being submitted
     * @param messageType        Message type of the payload to send when timer expires
     * @param payload            Payload to send when timer expires
     * @param msUntilExecute     Time in ms until the timer executes
     * @param timerRecurInterval How long to wait after timer execution for timer to recur
     * @param logger             context logger
     * @return a single of Message
     */
    public static Single<Message> createTimerMessage(HeadersInternalRequestHeaderV2 header,
                                                     String timerName, String messageType,
                                                     TLObject payload,
                                                     long msUntilExecute, long timerRecurInterval,
                                                     ContextLogger logger) {
        return MPFErrorHandlingUtil
                .validateSubmitMessageTimerRequest(messageType, timerName, payload, msUntilExecute)
                .andThen(NotificationMessageUtils.createFactMessage(logger,
                        MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V2_TYPE,
                        new MessageServiceManagerTimerMessagePayloadV1()
                                .withData(new Data()
                                        .withTimerName(timerName)
                                        .withMessageType(messageType)
                                        .withPayload(Json.encode(payload).get())
                                        .withRunAtTime(System.currentTimeMillis()
                                                + msUntilExecute)
                                        .withIsRecurring(timerRecurInterval > 0)
                                        .withTimerRecurringInterval(timerRecurInterval)
                                        .withAuthZToken(header.getContext().getAuthzToken())
                                        .withLicensePlate(header.getLicensePlate())
                                        .withLocalizationCode(header.getLocalizationCode())
                                        .withProcessNetworkIdentifier(header.getProcessNetworkId())
                                        .withContextualOwner(header.getContextualOwner())
                                        .withOwnerIdentifier(header.getContext().getOwnerId())
                                        .withHeaderStack(Json.encode(header.getStack())
                                                .orElse(""))), header, Optional.empty()));
    }

    /**
     * Creates a timer message for a request or fact from a message handler.
     *
     * @param mpfIntermediateMessage    -intermediate message
     * @param payload                   -payload of message
     * @param messageType               -messageType of message
     * @param messageService            -messageService of message
     * @param timerName                 -name of timer
     * @param msUntilExecute            -milliseconds until timer should execute
     * @param translateClient           -translateClient
     * @param disableTranslate          -boolean for disabling translate
     * @param contextLogger             -logger to use
     * @param recurInterval             -interval for timer to recur
     * @param recurIntervalType         -type of interval
     * @param messageOptions            -the message options
     * @return  New submit timer message
     */
    public static Single<Message> createTimerMessage(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                     String payload, String messageType, String messageService,
                                                     String timerName, long msUntilExecute,
                                                     TranslateClient translateClient, boolean disableTranslate,
                                                     ContextLogger contextLogger,
                                                     int recurInterval, TimeUnit recurIntervalType,
                                                     MessageOptions messageOptions) {
        return RequestMessageUtils.getUpdatedStackForRequestMessage(mpfIntermediateMessage)
                .flatMap(updatedMessageStack -> createTimerMessage(mpfIntermediateMessage, payload, messageType,
                        messageService, timerName, msUntilExecute, updatedMessageStack, translateClient,
                        disableTranslate, contextLogger, recurInterval, recurIntervalType, messageOptions));
    }

    /**
     * Creates a timer message for a request or fact from a message handler.
     *
     * @param mpfIntermediateMessage    -intermediate message
     * @param payload                   -payload of message
     * @param messageType               -messageType of message
     * @param messageService            -messageService of message
     * @param timerName                 -name of timer
     * @param msUntilExecute            -milliseconds until timer should execute
     * @param updatedMessageStack       -message stack of message
     * @param translateClient           -translateClient
     * @param disableTranslate          -boolean for disabling translate
     * @param contextLogger             -logger to use
     * @param recurInterval             -interval for timer to recur
     * @param recurIntervalType         -type of interval
     * @param messageOptions            -the message options
     * @return  New submit timer message
     */
    public static Single<Message> createTimerMessage(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                     String payload, String messageType,
                                                     String messageService, String timerName,
                                                     long msUntilExecute, List<MessageStackEntry> updatedMessageStack,
                                                     TranslateClient translateClient,
                                                     boolean disableTranslate, ContextLogger contextLogger,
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
        return MultiRegionMessageUtils.getAvailableTLRegions(contextLogger)
                .flatMapCompletable(availableRegions ->
                        Completable.fromAction(() -> {
                            MessageUtils.validateMessageOptions(messageOptions, availableRegions, contextLogger);
                        })).andThen(Single.defer(() ->
                        Single.just(MultiRegionMessageUtils.getDestinationTLRegion(messageOptions))
                ))
                .flatMap(destinationRegion ->
                        MessageTimerUtils.validateTimer(PAUSE_TIMER_NAME + timerName, msUntilExecute)
                                .andThen(Single.defer(() ->
                                        // Check for message flow data and destination region,
                                        // if either exist, send timer message payload to the v3 submit timer handler.
                                        Objects.isNull(mpfIntermediateMessage.getMessage().getMessageFlow())
                                                && Objects.isNull(message.getDestinationTLRegion())
                                                ? createTimerMessagePayloadV1(header, mpfIntermediateMessage, message,
                                                payload, messageType, messageService, timerName, msUntilExecute,
                                                translateClient, disableTranslate, contextLogger, recurInterval,
                                                recurIntervalType, finalProcessNetworkId, maxRetryCount,
                                                parkBackOffInSeconds, updatedMessageStack)
                                                : createTimerMessagePayloadV2(header, mpfIntermediateMessage, message,
                                                payload, messageType, messageService, timerName, msUntilExecute,
                                                translateClient, disableTranslate, contextLogger, recurInterval,
                                                recurIntervalType, finalProcessNetworkId, maxRetryCount,
                                                parkBackOffInSeconds, updatedMessageStack,
                                                mpfIntermediateMessage.getMessage().getMessageFlow(),
                                                destinationRegion.orElse(null)))));
    }

    /**
     * Creates a timer message for a request or fact to be replayed which includes the message flow state.
     * The message is sent to the v3 timer submit handler in MSM which will process the message flow state.
     *
     * @param header                    -internal request header
     * @param mpfIntermediateMessage    -intermediate message
     * @param message                   -message
     * @param payload                   -payload of message
     * @param messageType               -messageType of message
     * @param messageService            -messageService of message
     * @param timerName                 -name of timer
     * @param msUntilExecute            -milliseconds until timer should execute
     * @param translateClient           -translateClient
     * @param disableTranslate          -boolean for disabling translate
     * @param contextLogger             -logger to use
     * @param recurInterval             -interval for timer to recur
     * @param recurIntervalType         -type of interval
     * @param finalProcessNetworkId     -final process network id
     * @param maxRetryCount             -max retry count
     * @param parkBackOffInSeconds      -pack back off in seconds
     * @param updatedMessageStack       -updated message stack
     * @param messageFlowState          -the message flow state
     * @return  New Fact Timer with a request payload.
     */
    private static Single<Message> createTimerMessagePayloadV2(
            HeadersInternalRequestHeaderV2 header, MPFIntermediateMessageV2 mpfIntermediateMessage, Message message,
            String payload, String messageType, String messageService, String timerName, long msUntilExecute,
            TranslateClient translateClient, boolean disableTranslate, ContextLogger contextLogger, int recurInterval,
            TimeUnit recurIntervalType, String finalProcessNetworkId, Integer maxRetryCount,
            Long parkBackOffInSeconds,
            List<MessageStackEntry> updatedMessageStack,
            TLMessageFlowState messageFlowState,
            String destinationRegion) {
        return NotificationMessageUtils.createFactMessage(
                contextLogger,
                MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V3_TYPE,
                new MessageServiceManagerTimerMessagePayloadV2()
                        .withData(new com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv2.Data()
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
                                .withStack(Json.encode(updatedMessageStack).orElse(""))
                                .withHeaderStack(Json.encode(header.getStack()).orElse(""))
                                .withRegion(destinationRegion)
                                .withCurrentRetryCount(message.getCurrentRetryCount())
                                .withMaxRetryCount(maxRetryCount)
                                .withParkBackOffInSeconds(parkBackOffInSeconds)
                                .withMessageFlowStatus(Json.convertValue(messageFlowState,
                                        MessageFlowStatusTypeDefinition.class)
                                        .getOrElseGet(er -> new MessageFlowStatusTypeDefinition()))
                        ),
                mpfIntermediateMessage.getUpdatedHeader(),
                disableTranslate ? Optional.empty() : Optional.of(translateClient));

    }

    /**
     * Creates a timer message for a request or fact to be replayed.
     *
     * @param header                    -internal request header
     * @param mpfIntermediateMessage    -intermediate message
     * @param message                   -message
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
     * @param finalProcessNetworkId     -final process network id
     * @param maxRetryCount             -max retry count
     * @param parkBackOffInSeconds      -pack back off in seconds
     * @param updatedMessageStack       -updated message stack
     * @return  New Fact Timer with a request payload.
     */
    private static Single<Message> createTimerMessagePayloadV1(
            HeadersInternalRequestHeaderV2 header, MPFIntermediateMessageV2 mpfIntermediateMessage, Message message,
            String payload, String messageType, String messageService, String timerName, long msUntilExecute,
            TranslateClient translateClient, boolean disableTranslate, ContextLogger defaultLogger, int recurInterval,
            TimeUnit recurIntervalType, String finalProcessNetworkId, Integer maxRetryCount,
            Long parkBackOffInSeconds, List<MessageStackEntry> updatedMessageStack) {

        return NotificationMessageUtils.createFactMessage(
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
                                .withStack(Json.encode(updatedMessageStack).orElse(""))
                                .withHeaderStack(Json.encode(header.getStack()).orElse(""))
                                .withCurrentRetryCount(message.getCurrentRetryCount())
                                .withMaxRetryCount(maxRetryCount)
                                .withParkBackOffInSeconds(parkBackOffInSeconds)
                        ),
                mpfIntermediateMessage.getUpdatedHeader(),
                disableTranslate ? Optional.empty() : Optional.of(translateClient));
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
                                        MessageTimerUtils.createTimerMessage(mpfIntermediateMessage,
                                                Json.encode(timerMessage.getPayload()).get(),
                                                timerMessage.getMessageType(),
                                                timerMessage.getMessageService(), timerMessage.getTimerName(),
                                                timerMessage.getMsUntilExecute(),
                                                translateClient, disableTranslate,
                                                defaultLogger, timerMessage.getRecurInterval(),
                                                timerMessage.getRecurIntervalType(),
                                                timerMessage.getMessageOptions()
                                        )))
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
                                                    boolean isRecurring, String timerName,
                                                    ContextLogger logger,
                                                    Set<String> duplicateName) {

        if (!duplicateName.add(timerName)) {
            logger.warn(timerName + " repeated for timers, timers with"
                    + " same name will get overridden! \n"
                    + "Assign different names to timer to avoid this behavior");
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

    /**
     * Decode message stack from submit timer message payload.
     *
     * @param timerMessagePayload Submit timer message payload to decode stack from.
     * @return Decoded message stack
     */
    public static List<MessageStackEntry> decodeMessageStack(
            MessageServiceManagerTimerMessagePayloadV1 timerMessagePayload) {
        return new Gson().fromJson(timerMessagePayload.getData().getStack(),
                new TypeToken<ArrayList<MessageStackEntry>>() {}.getType());
    }

    /**
     * Create name of timer for retrying a failed message, using message processing id for uniqueness.
     *
     * @param messageProcessingId Message processing id of error message for which the timer is being created.
     * @return Name to use for timer to retry failed message.
     */
    public static String createTimerNameForRetry(String messageProcessingId) {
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
        return timerName;
    }
}
