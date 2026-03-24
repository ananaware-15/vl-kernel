/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv5.MessageServiceManagerTimerMessagePayloadV5;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.utils.common.util.Guid;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev5.ActionFetchMessageTypeMessageTypeTypeDef.MessageClass.FACT;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getTimeNow;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.populateRetrialDefaultsIfNeeded;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.validateAndCreateRetrialConfiguration;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.validateMessageOptions;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.validatePublishFactRequest;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.getDestinationTLRegion;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.ERROR_RETRY_PARTITION_GROUP;

/**
 * Util class for message timers
 */
public class MessageTimerUtils extends NotificationMessageUtils {
    public static final String MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE =
            "message-service-manager:submit-message-timer";

    public static final String MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE =
            MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE + ":" + "v6";

    public static final String MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V5_TYPE =
            MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE + ":" + "v5";

    private static final String PAUSE_TIMER_NAME = "pauseDurationTimer-";
    private static final String TIMER_NAME_PATTERN = "^[a-zA-Z0-9_\\-]+$";
    private static final long LONG_ONE = 1L;
    public static final String PARENT_PROCESSING_ID = "parentProcessingId";

    /**
     * The method to create a Message instance for message timer
     *
     * @param header                        Internal request header
     * @param timerName                     Name of the timer being submitted
     * @param messageType                   Message type of the payload to send when timer expires
     * @param payload                       Payload to send when timer expires
     * @param msUntilExecute                Time in ms until the timer executes
     * @param timerRecurInterval            How long to wait after timer execution for timer to recur
     * @param intervalType                  TimeUnit of interval
     * @param messageOptions                Object containing message configuration oarams
     * @param logger                        context logger
     * @return a single of Message
     */
    public static Single<Message> createTimerMessage(HeadersInternalRequestHeaderV2 header,
                                                     String timerName, String messageType,
                                                     TLObject payload,
                                                     long msUntilExecute, long timerRecurInterval,
                                                     TimeUnit intervalType,
                                                     MessageOptions messageOptions,
                                                     ContextLogger logger) {
        return validateMessageOptions(messageOptions, logger)
                .toSingleDefault(new TLTimerMessageV2()
                        .withTimerName(timerName)
                        .withMessageType(messageType)
                        .withPayload(payload)
                        .withMsUntilExecute(msUntilExecute)
                        .withMessageOptions(buildTimerMessageOptions(messageOptions, timerName))
                        .withRecurInterval((int) timerRecurInterval)
                        .withRecurIntervalType(intervalType))
                .flatMap(timerMessage -> MessageTimerUtils
                        .validateSubmitMessageTimerRequest(messageType, timerName, payload, msUntilExecute)
                        .andThen(Single.defer(() -> createTimerMessagePayload(header,
                                0,
                                timerMessage,
                                null,
                                true,
                                logger,
                                header.getProcessNetworkId(),
                                messageOptions.getRetrialConfiguration().getMaxRetryCount(),
                                messageOptions.getRetrialConfiguration().getParkBackOffInSeconds(),
                                Collections.emptyList(),
                                null,
                                getDestinationTLRegion(messageOptions).orElse(null),
                                null, header.getContext().getEventId(), null, null, null))));
    }

    /**
     * Creates a timer message for a request or fact from a message handler.
     *
     * @param mpfIntermediateMessage    -intermediate message
     * @param translateClient           -translateClient
     * @param timerMessage              -Timer object to build message from
     * @param disableTranslate          -boolean for disabling translate
     * @param parentProcessingID        -the parent processing ID
     * @return  New submit timer message
     */
    private static Single<Message> createTimerMessage(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                      TranslateClient translateClient,
                                                      TLTimerMessageV2 timerMessage,
                                                      boolean disableTranslate, ContextLogger logger,
                                                      String parentProcessingID) {
        return Single.fromCallable(() -> mpfIntermediateMessage.getMessage().getMessageType()
                .startsWith(MPF_DECIDER_ERROR_MESSAGE_TYPE)
                && Objects.nonNull(timerMessage.getMessageOptions())
                && timerMessage.getMessageOptions().useOriginalMessageProcessingId())
                .flatMap(includeMessageKey -> RequestMessageUtils
                        .getUpdatedStackForRequestMessage(mpfIntermediateMessage)
                        .flatMap(updatedStack -> {
                            long messageProcessingStartedTime = getTimeNow();
                            String messageKey = determineMessageKey(includeMessageKey, mpfIntermediateMessage,
                                    timerMessage, messageProcessingStartedTime);
                            return createTimerMessage(mpfIntermediateMessage, updatedStack,
                                    translateClient, timerMessage, disableTranslate, logger, messageKey,
                                    parentProcessingID, null, messageProcessingStartedTime);
                        }))
                .map(messageTimer -> mpfIntermediateMessage.getMessage().getMessageType()
                        .equals(MPF_DECIDER_ERROR_MESSAGE_TYPE) ? messageTimer.withPartitionGroupConfiguration(
                                new PartitionGroupConfiguration().withPartitionGroupName(ERROR_RETRY_PARTITION_GROUP))
                        : messageTimer);
    }

    /**
     * Creates a timer message for a request or fact from a message handler.
     *
     * @param mpfIntermediateMessage       -intermediate message
     * @param updatedMessageStack          -message stack of message
     * @param translateClient              -translateClient
     * @param timerMessage                 -Timer object to build message from
     * @param disableTranslate             -boolean for disabling translate
     * @param contextLogger                -logger to use
     * @param messageKey                   -s3 message key
     * @param parentProcessingId           -parent processing ID
     * @param targetApp                    -App to target the timer for
     * @param messageProcessingStartedTime -messageProcessingStartedTime to set on message published by timer
     * @return  New submit timer message
     */
    public static Single<Message> createTimerMessage(MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                     List<MessageStackEntry> updatedMessageStack,
                                                     TranslateClient translateClient, TLTimerMessageV2 timerMessage,
                                                     boolean disableTranslate, ContextLogger contextLogger,
                                                     String messageKey, String parentProcessingId, String targetApp,
                                                     Long messageProcessingStartedTime) {
        HeadersInternalRequestHeaderV2 header = Optional.ofNullable(mpfIntermediateMessage.getUpdatedHeader())
                .orElse(mpfIntermediateMessage.getMessage().getContext().getHeaders());
        Message message = mpfIntermediateMessage.getMessage();

        Integer maxRetryCount = timerMessage.getRetrialConfiguration() != null
                ? timerMessage.getRetrialConfiguration().getMaxRetryCount()
                : message.getRetrialConfiguration() != null
                    ? message.getRetrialConfiguration().getMaxRetryCount()
                    : EnvironmentUtils.getDefaultParkMessageMaxRetryCount();

        Long parkBackOffInSeconds = timerMessage.getRetrialConfiguration() != null
                ? timerMessage.getRetrialConfiguration().getParkBackOffInSeconds()
                : message.getRetrialConfiguration() != null
                    ? message.getRetrialConfiguration().getParkBackOffInSeconds()
                    : EnvironmentUtils.getDefaultParkMessageBackoffSeconds();

        MessageRetrialConfiguration validatedRetrialConfig = validateAndCreateRetrialConfiguration(
                parkBackOffInSeconds, maxRetryCount);

        String processNetworkId = header.getProcessNetworkId();

        Optional<MPFS3TagFile> tagFile;
        if (Objects.nonNull(timerMessage.getMessageOptions())) {
            if (Objects.nonNull(timerMessage.getMessageOptions().getHeadersOverride())) {
                processNetworkId = timerMessage.getMessageOptions().getHeadersOverride().getProcessNetworkId();
            }
            tagFile = Optional.ofNullable(timerMessage.getMessageOptions().getMpfS3TagFile());
        } else {
            tagFile = Optional.empty();
        }
        String finalProcessNetworkId = processNetworkId;
        return MultiRegionMessageUtils.getAvailableTLRegions(contextLogger)
                .flatMapCompletable(availableRegions ->
                        Completable.fromAction(() ->
                                validateMessageOptions(timerMessage.getMessageOptions(), availableRegions,
                                        contextLogger)))
                .andThen(Single.defer(() -> Single.just(getDestinationTLRegion(timerMessage.getMessageOptions()))))
                .flatMap(destinationRegion ->
                        MessageTimerUtils.validateTimer(PAUSE_TIMER_NAME + timerMessage.getTimerName(),
                                        timerMessage.getMsUntilExecute())
                                .andThen(Single.defer(() -> createTimerMessagePayload(header,
                                        message.getCurrentRetryCount(), timerMessage, translateClient, disableTranslate,
                                        contextLogger, finalProcessNetworkId,
                                        validatedRetrialConfig.getMaxRetryCount(),
                                        validatedRetrialConfig.getParkBackOffInSeconds(),
                                        updatedMessageStack,
                                        mpfIntermediateMessage.getMessage().getTransactionObjectId(),
                                        destinationRegion.orElse(null),
                                        messageKey, parentProcessingId, message.getMessageError(), targetApp,
                                        messageProcessingStartedTime)
                                )))
                .doOnSuccess(outgoingMessage -> tagFile.ifPresent(outgoingMessage::setMpfS3TagFile));
    }

    /**
     * Create a timer message for error retry.
     *
     * @param intermediateMessage   IntermediateMessage
     * @param waitIntervalSeconds   Wait interval in seconds
     * @param disableTranslate      disable translate
     * @param translateClient       TranslateClient
     * @param currentAppName        Name of the current app
     * @return Single of message
     */
    public static Single<Message> createTimerMessageForReplay(MPFIntermediateMessageV2 intermediateMessage,
                                                              long waitIntervalSeconds,
                                                              boolean disableTranslate,
                                                              TranslateClient translateClient,
                                                              String currentAppName) {
        boolean isFact = MPFMessageClass.FACT == intermediateMessage.getMessage().getMessageClass();
        String targetApp = isFact ? currentAppName : null;
        return Single.fromCallable(intermediateMessage::getMessage)
                .flatMap(message -> Json.decodeValue(message.getPayload(), GenericTLObject.class).toSingle())
                .flatMap(payloadJson -> Single.fromCallable(() -> {
                    Message message = intermediateMessage.getMessage();
                    String timerName = createTimerNameForRetry(message.getMessageProcessingId(), isFact, targetApp);
                    MessageOptions messageOptions = new MessageOptions()
                            .withRetrialConfiguration(message.getRetrialConfiguration())
                            .withPartitionGroupConfiguration(message.getPartitionGroupConfiguration());
                    messageOptions = setTimerNameAsPartitionKey(messageOptions, timerName);
                    return new TLTimerMessageV2()
                            .withMessageOptions(messageOptions)
                            .withMessageService(message.getMessageService())
                            .withPayload(payloadJson)
                            .withMessageType(message.getMessageType())
                            .withTimerName(timerName)
                            .withMsUntilExecute(waitIntervalSeconds * 1000)
                            .withRecurInterval(0)
                            .withRecurIntervalType(null);
                }))
                .flatMap(timerMessage -> createTimerMessage(intermediateMessage,
                        intermediateMessage.getMessage().getStack(), translateClient, timerMessage, disableTranslate,
                        intermediateMessage.getContextLogger(), intermediateMessage.getMessage().getS3MessageKey(),
                        intermediateMessage.getMessage().getParentProcessingId(), targetApp, null))
                .map(messageTimer -> messageTimer.withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                        .withPartitionGroupName(ERROR_RETRY_PARTITION_GROUP)));
    }

    /**
     * Builds message options for timer creation by applying retrial defaults
     * and setting the partition key to the timer name.
     *
     * @param messageOptions base message options to populate and update
     * @param timerName      timer name to use as the partition key
     * @return populated message options with retrial defaults and partition key set
     */
    private static MessageOptions buildTimerMessageOptions(MessageOptions messageOptions, String timerName) {
        MessageOptions resolvedMessageOptions = populateRetrialDefaultsIfNeeded(messageOptions);
        resolvedMessageOptions = setTimerNameAsPartitionKey(resolvedMessageOptions, timerName);
        return resolvedMessageOptions;
    }

    /**
     * Determine whether to use the existing message key or create a new one of requests,
     * or make new on consuming side for facts
     *
     * @param includeMessageKey            whether to include the existing message key
     * @param mpfIntermediateMessage       intermediate message
     * @param timerMessage                 timer message to create
     * @param messageProcessingStartedTime messageProcessingStartedTime that will be set for message published by timer
     * @return message key for new timer message
     */
    private static String determineMessageKey(boolean includeMessageKey,
                                              MPFIntermediateMessageV2 mpfIntermediateMessage,
                                              TLTimerMessageV2 timerMessage,
                                              long messageProcessingStartedTime) {
        if (includeMessageKey) {
            mpfIntermediateMessage.setMessageStateToAwaitResponse(timerMessage.getMessageService(),
                    messageProcessingStartedTime);
            return mpfIntermediateMessage.getMessage().getS3MessageKey();
        } else {
            if (Objects.isNull(mpfIntermediateMessage.getMessageStateHolder().getMessageState())
                    && !timerMessage.isSendNoResponse()
                    && Objects.nonNull(timerMessage.getMessageService())) {
                String messageProcessingId = String.format("%s-%s-%s", timerMessage.getMessageService(), "PROCESS",
                        Guid.type1());
                mpfIntermediateMessage.setMessageStateToAwaitResponse(timerMessage.getMessageService(),
                        messageProcessingStartedTime);
                return MPFS3Helper.generateStaticS3KeyForV2Message(messageProcessingId,
                        mpfIntermediateMessage.getMessage().getContext().getHeaders().getContext().getOwnerId(),
                        messageProcessingStartedTime,
                        mpfIntermediateMessage.getMessage().getContext().getHeaders().getDataspace());
            } else {
                return null;
            }
        }
    }

    /**
     * Creates a timer message for a request or fact to be.
     * The message is sent to the v3 timer submit handler in MSM
     *
     * @param header                       -internal request header
     * @param currentRetryCount            -Current retry count of message
     * @param timerMessage                 -Timer Object used to create message
     * @param translateClient              -translateClient
     * @param disableTranslate             -boolean for disabling translate
     * @param contextLogger                -logger to use
     * @param finalProcessNetworkId        -final process network id
     * @param maxRetryCount                -max retry count
     * @param parkBackOffInSeconds         -pack back off in seconds
     * @param updatedMessageStack          -updated message stack
     * @param transactionObjectId          -S3 location of Transaction object
     * @param targetApplication            -Application to target the timer att
     * @param messageProcessingStartedTime -messageProcessingStartedTime to set for timer-published message
     * @return New Fact Timer with a request payload.
     */
    private static Single<Message> createTimerMessagePayload(
            HeadersInternalRequestHeaderV2 header, int currentRetryCount, TLTimerMessageV2 timerMessage,
            TranslateClient translateClient, boolean disableTranslate, ContextLogger contextLogger,
            String finalProcessNetworkId, Integer maxRetryCount, Long parkBackOffInSeconds,
            List<MessageStackEntry> updatedMessageStack, String transactionObjectId,
            String destinationRegion, String messageKey, String parentProcessingID, MessageError messageError,
            String targetApplication, Long messageProcessingStartedTime) {

        String lp = header.getLicensePlate();
        Map<String, Object> headerStack = header.getStack();

        if (timerMessage.isSendNoResponse()) {
            lp = MessageUtils.trimLicensePlate(contextLogger, lp);
            headerStack = MessageUtils.trimStack(contextLogger, headerStack);
            updatedMessageStack = Collections.emptyList();
        }

        Map<String, Object> finalHeaderStack = headerStack;
        String finalLp = lp;
        List<MessageStackEntry> finalUpdatedMessageStack = updatedMessageStack;
        boolean useLatestTimerMessageType = MPFConfigRetriever.getInstance().useServiceIdInTimers();
        return Json.encode(timerMessage.getPayload()).toSingle()
                .flatMap(payloadJson -> new TimerPayloadBuilder()
                        .withAuthZToken(header.getContext().getAuthzToken())
                        .withLicensePlate(finalLp)
                        .withLocalizationCode(header.getLocalizationCode())
                        .withProcessNetworkIdentifier(finalProcessNetworkId)
                        .withContextualOwner(header.getContextualOwner())
                        .withMessageKey(messageKey)
                        .withOwnerIdentifier(header.getContext().getOwnerId())
                        .withStack(Json.encode(finalUpdatedMessageStack).orElse(""))
                        .withHeaderStack(Json.encode(finalHeaderStack).orElse(""))
                        .withDestinationRegion(destinationRegion)
                        .withCurrentRetryCount(currentRetryCount)
                        .withMaxRetryCount(maxRetryCount)
                        .withParkBackOffInSeconds(parkBackOffInSeconds)
                        .withTransactionObjectId(transactionObjectId)
                        .withPartitionGroupConfiguration(Optional.ofNullable(timerMessage.getMessageOptions())
                                .map(MessageOptions::getPartitionGroupConfiguration)
                                .orElse(null))
                        .withParentProcessingID(parentProcessingID)
                        .withServiceId(header.getServiceId())
                        .withTimerMessage(timerMessage)
                        .withMessageError(messageError)
                        .withTargetApplication(targetApplication)
                        .withMessageProcessingStartedTime(messageProcessingStartedTime)
                        .buildTimerPayload())
                        .flatMap(timerMessagePayload -> NotificationMessageUtils.createFactMessage(contextLogger,
                                useLatestTimerMessageType
                                        ? MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE
                                        : MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V5_TYPE,
                                timerMessagePayload,
                                header,
                                disableTranslate ? Optional.empty() : Optional.ofNullable(translateClient),
                                new MessageRetrialConfiguration().withMaxRetryCount(maxRetryCount)
                                        .withParkBackOffInSeconds(parkBackOffInSeconds), parentProcessingID));

    }

    /**
     * This method validates the timerList in the response
     * and returns a Single of list created from timer facts
     * @param translatedClient       - translated mpfIntermediateMessage
     * @param timerMessages          - List of TimerMessages
     * @param mpfIntermediateMessage - MPF intermediate message
     * @param disableTranslate       - whether tran
     * @param defaultLogger          - whether the translated client in null
     * @param parentProcessingId     - parent processing ID
     * @return                       - Single list of timer messages
     */
    public static Single<List<Message>> validateAndCreateTimerMessages(Single<TranslateClient> translatedClient,
                                                                       List<TLTimerMessageV2> timerMessages,
                                                                       MPFIntermediateMessageV2 mpfIntermediateMessage,
                                                                       boolean disableTranslate,
                                                                       ContextLogger defaultLogger,
                                                                       String parentProcessingId) {
        Set<String> duplicateName = new HashSet<>();
        return translatedClient
                .flatMap(translateClient -> Single.just(timerMessages)
                        .flatMapObservable(Observable::fromIterable)
                        .flatMapSingle(timerMessage ->
                                MessageTimerUtils.validateTimerComplete(
                                        timerMessage.getRecurInterval(), timerMessage.getRecurIntervalType(),
                                        timerMessage.getRecurIntervalType() != null,
                                        timerMessage.getTimerName(), defaultLogger, duplicateName
                                ).andThen(Single.defer(() -> {
                                    TLTimerMessageV2 resolvedTimerMessage = timerMessage.withMessageOptions(
                                            setTimerNameAsPartitionKey(timerMessage.getMessageOptions(),
                                                    timerMessage.getTimerName()));
                                    return MessageTimerUtils.createTimerMessage(mpfIntermediateMessage, translateClient,
                                            resolvedTimerMessage, disableTranslate, defaultLogger, parentProcessingId);
                                }))
                        ).doOnComplete(() -> MessageTimerUtils.cleanSet(duplicateName))
                        .toList());
    }

    /**
     * Ensure message options contain a partition group configuration whose partition key is set
     * to the timer name.
     *
     * @param messageOptions message options to update, allowed to be null
     * @param timerName      timer name to use as the partition key
     * @return message options with a partition key set to the timer name
     */
    private static MessageOptions setTimerNameAsPartitionKey(MessageOptions messageOptions, String timerName) {
        MessageOptions resolvedMessageOptions = Optional
                .ofNullable(messageOptions)
                .orElseGet(MessageOptions::new);
        PartitionGroupConfiguration resolvedPartitionGroupConfiguration = Optional
                .ofNullable(resolvedMessageOptions.getPartitionGroupConfiguration())
                .orElseGet(PartitionGroupConfiguration::new);
        return resolvedMessageOptions.withPartitionGroupConfiguration(
                resolvedPartitionGroupConfiguration.withPartitionKey(timerName));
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
     * Validate the submit message timer request
     *
     * @param messageType    Message type
     * @param timerName      Name of the message timer
     * @param payload        Payload
     * @param msUntilExecute Time in milliseconds until timer executes
     * @return Completable
     */
    static Completable validateSubmitMessageTimerRequest(String messageType, String timerName, TLObject payload,
                                                         long msUntilExecute) {
        return MessageTimerUtils.validateTimer(timerName, msUntilExecute)
                .andThen(Completable.defer(() -> validatePublishFactRequest(messageType, payload)));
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
            MessageServiceManagerTimerMessagePayloadV5 timerMessagePayload) {
        return new Gson().fromJson(timerMessagePayload.getData().getStack(),
                new TypeToken<ArrayList<MessageStackEntry>>() {}.getType());
    }

    /**
     * Create name of timer for retrying a failed message, using message processing id for uniqueness.
     * Colons in the message processing id will be replaced by underscore for a valid timer name.
     *
     * @param messageProcessingId Message processing id of error message for which the timer is being created.
     * @param isFact              Indicate if the failed message is a fact
     * @param appName             Current application name
     * @return Name to use for timer to retry failed message.
     */
    public static String createTimerNameForRetry(String messageProcessingId, boolean isFact, String appName) {
        String timerName =  PAUSE_TIMER_NAME + messageProcessingId.replaceAll(":", "_");

        if (isFact) {
            timerName = timerName + "_" + appName;
        }
        return timerName;
    }

    /**
     * Update the message stack for building a timer request.
     *
     * @param stack Stack to update
     * @return Single of message stack
     */
    public static Single<List<MessageStackEntry>> updateStackForTimerRequest(List<MessageStackEntry> stack) {
        return Single.fromCallable(() -> CollectionUtils.isNotEmpty(stack))
              .flatMap(stackIsPopulated -> stackIsPopulated
                      ? clearStackIfNeeded(stack)
                      : Single.just(Collections.emptyList()));
    }

    /**
     * Clear the stack, if the last entry is a FACT message.
     *
     * @param stack Stack to update
     * @return Single of message stack
     */
    private static Single<List<MessageStackEntry>> clearStackIfNeeded(List<MessageStackEntry> stack) {
        String messageType = stack.get(stack.size() - 1).getMessageType();
        if (MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(messageType)) {
            return Single.just(stack);
        }

        return MPFConfigRetriever.getInstance().getConfigForMessageType(messageType)
                .map(redisMessageType -> {
                    if (redisMessageType.getMessageClass() == FACT) {
                        return Collections.emptyList();
                    }
                    return stack;
                });
    }
}
