/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.fasterxml.jackson.core.type.TypeReference;
import com.github.jknack.handlebars.internal.text.StringEscapeUtils;
import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.mpf.MPFConstants;
import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageContext;
import com.tracelink.dnp.adminutils.mpf.message.MessageRequestDetail;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.MessageS3Detail;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.ActionFetchMessageServiceMessageServiceTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev5.ActionFetchMessageTypeMessageTypeTypeDef;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.Data;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.EnvironmentManagerMpfErrorPayloadV2;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv5.MessageServiceManagerTimerMessagePayloadV5;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.exceptions.MPFIllegalArgumentException;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.InternalHeadersUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.tracing.TracingPolicy;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX;
import static com.tracelink.dnp.sdk.tracing.operation.OperationInformation.SpanOperationType.SEND_MESSAGE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.INVALID_DESTINATION_REGION;

/**
 * Util class for message
 * Created by itopping 22Dec2021
 */
public class MessageUtils {

    public static final String KAFKA_STORAGE_PAYLOAD_SIZE_KEY = "kafkaStoragePayloadSize";
    public static final String LICENSE_PLATE_DELIMITER = "-";
    public static final String MAX_NUMBER_OF_LICENSE_PLATE_SEGMENTS = "maxNumberOfLicensePlateSegments";
    public static final int MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT = 10240;
    public static final int MAX_PAYLOAD_SIZE_KAFKA_STORAGE_LIMIT = 1_000_000;
    public static final int MAX_NUM_OF_LP_SEGMENTS_DEFAULT = 100;

    public static final String DECIDER_MESSAGE_SERVICE_TYPE = "decider";
    public static final String ACTIVITY_MESSAGE_SERVICE_TYPE = "activity";
    public static final String TIMER_MESSAGE_PAYLOAD_SCHEMA = "message-service-manager:timerMessagePayload:";
    public static final String ERROR_MESSAGE_PAYLOAD_SCHEMA = "environment-manager:mpfErrorPayload:";

    private static final String AUTHZ_TOKEN_REGEX = "\"authzToken\":\"[^\"]*\"";
    protected static final String AUTHZ_TOKEN_CENSOR = "\"authzToken\":\"[CENSORED]\"";

    private static final String API_TOKEN_KEY_REGEX = "\"apiTokenKey\":\"[^\"]*\"";
    protected static final String API_TOKEN_KEY_CENSOR = "\"apiTokenKey\":\"[CENSORED]\"";

    private static final String API_TOKEN_SECRET_REGEX = "\"apiTokenSecret\":\"[^\"]*\"";
    protected static final String API_TOKEN_SECRET_CENSOR = "\"apiTokenSecret\":\"[CENSORED]\"";

    private static final String PAYLOAD_REGEX = "ayload\":\".*?}\"";
    protected static final String PAYLOAD_CENSOR = "ayload\":\"[CENSORED]\"";

    public static final String MPF_TARGET_APP_HEADER = "MPF_TARGET_APP";

    private static final Pattern PATTERN = Pattern
            .compile("(i18n\\.(solution|app)\\.)([a-zA-Z0-9-_]+\\.)*?(i18n)", Pattern.MULTILINE);

    /**
     * Retrieves the payload schema name for a given message type.
     *
     * @param messageType message type
     * @return payload schema name
     */
    public static Single<String> getPayloadSchemaNameForMessageType(String messageType) {
        return getMessageType(messageType)
                .map(ActionFetchMessageTypeMessageTypeTypeDef::getPayloadSchemaName);
    }

    /**
     * Retrieves the message type from Redis.  Replaces the messageType with its corresponding message type FQN
     * before doing the lookup.
     *
     * @param messageType message type name
     * @return Message type
     */
    public static Single<ActionFetchMessageTypeMessageTypeTypeDef> getMessageType(String messageType) {
        return MPFConfigRetriever.getInstance().getConfigForMessageType(getMessageTypeFqn(messageType))
                .flatMap(MessageUtils::validateMessageType);
    }

    /**
     * Fetches the kafka topic for a message.
     *
     * @param isFact         boolean for if the message is a fact.
     * @param messageType    Message type for the outgoing message
     * @param messageService Message service for the outgoing message, if present
     * @return kafka topic
     */
    public static Single<String> getKafkaTopicForMessage(boolean isFact, String messageType, String messageService) {
        return isFact
                ? getMessageType(messageType)
                .map(ActionFetchMessageTypeMessageTypeTypeDef::getDefaultTopicFqn)
                .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic)
                : MPFConfigRetriever.getInstance()
                .getConfigForMessageService(messageService)
                .map(ActionFetchMessageServiceMessageServiceTypeDef::getDefaultTopicFqn)
                .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic);
    }

    /**
     * The method translates Json encoded payload of messageInternal objects using translateClient
     * passed as the parameter. It performs translation only if the
     * pattern '(i18n\.(solution|app)\.)([a-zA-Z0-9-_]+\.)*(i18n)' matches are found in the payload string.
     * Example:
     * input -
     * payload - "{ \"message\": \"i18n.solution.incident.welcomeMessage.i18n This is Opus"}"
     * resourceValues for language en (retrieved from 'RESOURCE_TABLE:{solutionId}' hash) -
     * "incident.welcomeMessage": "Hi Tracelinkers."
     * output -
     * "{ \"message\": \"Hi Tracelinkers. This is Opus"}"
     * Sample keys:
     * 'i18n.solution.incident.currency.i18n'
     * 'i18n.solution.metadatamanager.gql.displayName.i18n'
     * 'i18n.app.experience-manager.message.error.NO_UISCREENS_MATCHING_ROUTE.i18n'
     * 'i18n.app.experience-manager.message.error.ERROR_GETTING_UISCREENS_BY_ROUTE.i18n'
     *
     * @param payload         the response payload.
     * @param translateClient solutionId associated with the request.
     * @return the translated payload or the same payload if there is an error.
     */
    public static String translatePayloadAct(String payload, TranslateClient translateClient) {
        Matcher matcher = PATTERN.matcher(payload);
        String[] finalKeys = new String[0];
        while (matcher.find()) {
            finalKeys = ArrayUtils.addAll(finalKeys, StringUtils.split(matcher.group(), " "));
        }
        if (ArrayUtils.isNotEmpty(finalKeys)) {
            Map<String, String> translatedMap = translateClient.translate(finalKeys);
            translatedMap.forEach((key, value) -> translatedMap.put(key, StringEscapeUtils.escapeJson(value)));
            return StringUtils.replaceEach(payload, translatedMap.keySet().toArray(new String[0]),
                    translatedMap.values().toArray(new String[0]));
        } else {
            return payload;
        }
    }


    /**
     * This method is used to translate payload of decider and notification messageInternal objects
     * It calls the translate method only if the translateClient is present. It accepts a payload object,
     * context logger and method name to log the caller if there is an encoding error.
     *
     * @param logger          context logger to log errors
     * @param payloadObject   the response payloadObject.
     * @param method          caller method
     * @param translateClient solutionId associated with the request.
     * @return the translated payload or the same payload if there is an error.
     * @throws MPFIllegalArgumentException exception thrown if unable to get the payload
     */
    public static String getPayload(ContextLogger logger, TLObject payloadObject, String method,
                                    Optional<TranslateClient> translateClient) throws MPFIllegalArgumentException {
        Try<String> payloadTry = payloadObject instanceof TLJsonObject
                ? ((TLJsonObject) payloadObject).encode()
                : Json.encode(payloadObject);

        String errMsg = "Error occurred during " + method + " encoding of translated payload:";
        String payload = payloadTry.onFailure(error ->
                        logger.error(errMsg, error))
                .orElseThrow(err -> new MPFIllegalArgumentException(errMsg, err));
        return translateClient.isPresent() ? translatePayloadAct(payload, translateClient.get()) : payload;
    }

    /**
     * Creates a clone of the given internal request header, replacing some fields with the header values provided
     * in the given TimerFactHolder.
     *
     * @param headerV2   HeadersInternalRequestHeaderV2
     * @param factHolder timerFactHolder with header values
     * @return Internal request header based on the given header and header values for a timer-published message.
     */
    public static HeadersInternalRequestHeaderV2 createTimerMessageInternalRequestHeader(
            HeadersInternalRequestHeaderV2 headerV2,
            TimerFactHolder factHolder) {
        HeadersInternalRequestHeaderV2 timerPublishedMessageHeader = InternalHeadersUtils.cloneHeaders(headerV2);
        timerPublishedMessageHeader.getContext().setAuthzToken(factHolder.getAuthzToken());
        timerPublishedMessageHeader.setLicensePlate(factHolder.getLicensePlate());
        timerPublishedMessageHeader.setLocalizationCode(factHolder.getLocalizationCode());
        timerPublishedMessageHeader.setProcessNetworkId(factHolder.getProcessNetworkId());
        timerPublishedMessageHeader.setBusinessObject(factHolder.getBusinessObject());
        timerPublishedMessageHeader.setContextualOwner(factHolder.getContextualOwner());
        timerPublishedMessageHeader.getContext().setOwnerId(factHolder.getOwnerId());
        timerPublishedMessageHeader.setServiceId(factHolder.getServiceId());
        Map<String, Object> stackMap = Optional.ofNullable(Json.decodeValue(
                factHolder.getHeaderStack(), TypeReferences.MAP_STRING_OBJECT).orElse(new HashMap<>()))
                // Making sure that factHolder.getHeaderStack() is not "null" string
                .orElse(new HashMap<>());
        timerPublishedMessageHeader.setStack(stackMap);
        // Calling app is the last entry, so CallStackUtils.getCallingAppName, which uses the penultimate, can't be used
        String callingAppName = Optional.ofNullable(stackMap.get(String.valueOf(stackMap.size() - 1)))
                .map(callStackEntry -> CallStackUtils.getAppName((String) callStackEntry))
                .orElse(headerV2.getContext().getAppName());
        timerPublishedMessageHeader.getContext().setAppName(callingAppName);

        return timerPublishedMessageHeader;
    }

    /**
     * Creates a logger to be used for message handler processing.
     *
     * @param headers          Internal Headers
     * @param handlerClassName Simple class name of the handler to build the object from
     * @param moduleContext    ModuleContext
     * @return ContextLogger
     */
    public static ContextLogger createLoggerForHandler(HeadersInternalRequestHeaderV2 headers,
                                                       String handlerClassName, ModuleContext moduleContext) {
        return Utils.createLogger(headers, handlerClassName, moduleContext);
    }

    /**
     * Get epoch mili from Instant.
     *
     * @return long epoch mili
     */
    public static long getTimeNow() {
        return Instant.now().toEpochMilli();
    }

    /**
     * Censors the AuthZ token, api key, and api secret in a JSON string before we log it.
     *
     * @param s3Message Message from S3 to censor
     * @return S3 message with AuthZ Token, api key, and api secret censored
     */
    public static String censorSensitiveData(String s3Message) {
        return s3Message.replaceAll(AUTHZ_TOKEN_REGEX, AUTHZ_TOKEN_CENSOR)
                .replaceAll(API_TOKEN_KEY_REGEX, API_TOKEN_KEY_CENSOR)
                .replaceAll(API_TOKEN_SECRET_REGEX, API_TOKEN_SECRET_CENSOR)
                .replaceAll(PAYLOAD_REGEX, PAYLOAD_CENSOR);
    }

    /**
     * Censors the AuthZ token, api key, and api secret in list of kafka records
     *
     * @param recordList list of kafka records to censor
     * @return string of all given kafka records with censored data
     */
    public static String censorSensitiveData(List<KafkaConsumerRecord<String, String>> recordList) {
        List<String> censoredList = recordList.stream().map(record ->
                censorSensitiveData(record.toString())).collect(Collectors.toList());
        if (censoredList.size() > 1) {
            return StringUtils.join(", ", censoredList);
        }
        return censoredList.toString();
    }

    /**
     * Creates a context logger for the given module context and class name
     *
     * @param moduleContext module context
     * @param className     Name of the class
     * @return ContextLogger instance
     */
    public static ContextLogger createContextLogger(ModuleContext moduleContext, String className) {
        return Utils.createStartUpLogger(className, GlobalConstants.INITIAL_LP, moduleContext);
    }


//**********************************************
    //V2 methods below here
//**********************************************


    /**
     * Create a new Message with minimum values
     *
     * @param stack  Stack for the new message
     * @param header Headers for the message being created
     * @param logger Context logger
     * @param parentProcessingId Parent processing ID
     * @return The new Message
     */
    public static Message createNewMessage(List<MessageStackEntry> stack, HeadersInternalRequestHeaderV2 header,
                                           ContextLogger logger, String parentProcessingId) {
        return new Message()
                .withSchemaVersion("2")
                .withStack(stack)
                .withParentProcessingId(parentProcessingId)
                .withContext(new MessageContext()
                        .withHeaders(EventUtils.createHeaderV2(header, null, null, logger))
                        .withPublishingOwnerId(header.getContext().getOwnerId()))
                .withS3Details(new MessageS3Detail()
                        .withSubscribingApps(new ArrayList<>())
                        .withChildList(new ArrayList<>())
                        .withHistory(new ArrayList<>())
                );
    }

    /**
     * The method to create a Message instance for sending a v2 message
     *
     * @param logger                      - contextLogger to log errors
     * @param messageType                 - message type
     * @param messageService              - message service
     * @param payload                     - payload
     * @param header                      - Header for the message being sent
     * @param redisMessageType            - Message type from Redis
     * @param messageProcessingId         - Message ID based off the GUID and type/service
     * @param destinationTLRegion         - Destination region for message
     * @param originatingTLRegion         - Region where message was created
     * @param messageOptions              - Message Options for the message
     * @param translateClient             - translateClient
     * @param stack                       - message stack to persist
     * @param transactionObjectId         - transactionObjectId information
     * @param parentProcessingID          - the parent processingId
     * @return Message object for sending an MPF request
     * @throws MPFIllegalArgumentException Exception thrown if there is an issue getting the payload
     */
    public static Message createMessage(ContextLogger logger, String messageType, String messageService,
                                        TLObject payload, HeadersInternalRequestHeaderV2 header,
                                        ActionFetchMessageTypeMessageTypeTypeDef redisMessageType,
                                        String messageProcessingId,
                                        String destinationTLRegion, String originatingTLRegion,
                                        MessageOptions messageOptions,
                                        Optional<TranslateClient> translateClient, List<MessageStackEntry> stack,
                                        String transactionObjectId,
                                        String parentProcessingID) throws MPFIllegalArgumentException {
        long timeNow = MessageUtils.getTimeNow();
        if (null == stack) {
            stack = new ArrayList<>();
        }
        Message message = MessageUtils.createNewMessage(stack, header, logger, parentProcessingID)
                .withS3MessageFile(messageProcessingId)
                .withPartitionGroupConfiguration(messageOptions.getPartitionGroupConfiguration())
                .withMpfS3TagFile(messageOptions.getMpfS3TagFile())
                //All BaseMessageDetail setters below this line
                .withMessageProcessingId(messageProcessingId)
                .withMessageType(messageType)
                .withMessageService(messageService)
                .withStepName(null)
                .withMessagePublishedTime(timeNow)
                .withMessageProcessingStartedTime(timeNow)
                .withPaused(false)
                .withTransactionObjectId(transactionObjectId)
                .withDestinationTLRegion(destinationTLRegion)
                .withOriginatingTLRegion(originatingTLRegion)
                .withContextVariables(new HashMap<>())
                .withMessageClass(redisMessageType.getMessageClass())
                .withPayloadSchemaName(redisMessageType.getPayloadSchemaName())
                .withPayload(MessageUtils.getPayload(logger, payload, "sendRequest", translateClient))
                .withTotalMessageSize(0L);
        return MessageKeyUtils.populateS3MessageKeyForSelf(message);
    }

    /**
     * The method to create a v2 Message from an executed Request timer.
     *
     * @param logger              - contextLogger to log errors
     * @param header              - Header for the message being sent
     * @param redisMessageType    - Message type from Redis
     * @param messageProcessingId - Message ID based off the GUID and type/service
     * @param translateClient     - translateClient
     * @param stack               - message stack to persist
     * @param timerHolder         - holder for timer values
     * @return Message object for sending an MPF request
     */
    public static Single<Message> createTimerRequestMessage(ContextLogger logger,
                                                            HeadersInternalRequestHeaderV2 header,
                                                            ActionFetchMessageTypeMessageTypeTypeDef redisMessageType,
                                                            String messageProcessingId,
                                                            Optional<TranslateClient> translateClient,
                                                            List<MessageStackEntry> stack,
                                                            TimerRequestHolder timerHolder) {
        long timeNow = MessageUtils.getTimeNow();
        List<MessageStackEntry> finalStack;
        finalStack = Objects.requireNonNullElseGet(stack, ArrayList::new);
        long messageProcessingStartedTime =
                Optional.ofNullable(timerHolder.getMessageProcessingStartedTime()).orElse(timeNow);
        return MultiRegionMessageUtils.getCurrentTLRegion(logger)
                .map(currentRegion -> MessageKeyUtils.populateS3MessageKeyForSelf(new Message()
                        .withS3MessageFile(messageProcessingId)
                        .withSchemaVersion("2")
                        .withStack(finalStack)
                        .withMessageFlow(timerHolder.getMessageFlowState())
                        .withContext(new MessageContext()
                                .withHeaders(header)
                                .withPublishingOwnerId(header.getContext().getOwnerId()))
                        .withS3Details(new MessageS3Detail()
                                .withSubscribingApps(new ArrayList<>())
                                .withChildList(new ArrayList<>())
                                .withHistory(new ArrayList<>()))
                        .withCurrentRetryCount(timerHolder.getCurrentRetryCount())
                        //All BaseMessageDetail setters below this line
                        .withMessageProcessingId(messageProcessingId)
                        .withMessageType(timerHolder.getMessageType())
                        .withMessageService(timerHolder.getMessageService())
                        .withStepName(null)
                        .withMessagePublishedTime(timeNow)
                        .withMessageProcessingStartedTime(messageProcessingStartedTime)
                        .withPaused(false)
                        .withOriginatingTLRegion(currentRegion.orElse(null))
                        .withDestinationTLRegion(timerHolder.getDestinationRegion() == null
                                ? currentRegion.orElse(null)
                                : timerHolder.getDestinationRegion())
                        .withContextVariables(new HashMap<>())
                        .withMessageClass(redisMessageType.getMessageClass())
                        .withPayloadSchemaName(redisMessageType.getPayloadSchemaName())
                        .withPayload(MessageUtils.getPayload(logger, timerHolder.getPayload(), "sendRequest",
                                translateClient))
                        .withPartitionGroupConfiguration(timerHolder.getPartitionGroupConfiguration())
                        .withTransactionObjectId(timerHolder.getTransactionObjectId()))
                        .withSendNoResponse(finalStack.isEmpty())
                        .withParentProcessingId(timerHolder.getParentProcessingId())
                        .withMessageError(timerHolder.getMessageError())
                );
    }

    /**
     * The method to create a Message instance for sending a v2 response message
     *
     * @param logger                       - contextLogger to log errors
     * @param messageType                  - message type
     * @param messageService               - message service
     * @param payload                      - payload
     * @param header                       - Header for the message being sent
     * @param redisMessageType             - Message type from Redis
     * @param messageProcessingId          - Message ID of the corresponding request message
     * @param messageProcessingStartedTime - Message processing started time from the corresponding request message
     * @param s3MessageKey                 - Full S3 key where response message will be stored
     * @param destinationTLRegion          - Destination region for response message
     * @param originatingTLRegion          - Region where response message was created
     * @param partitionGroupConfiguration  - Configuration for partition group to publish response
     * @param translateClient              - translateClient
     * @param stack                        - message stack to persist
     * @param messageRequestDetail         - message request details to preserve
     * @param transactionObjectId          - Workflow object id
     * @param retryConfig                  - retry config on message
     * @param parentProcessingId           - parent processing ID
     * @param mpfs3TagFile                 - File to tag for response message
     * @return Message object for sending an MPF response
     * @throws MPFIllegalArgumentException Exception thrown if there is an issue retrieving the payload
     */
    public static Message createResponseMessage(ContextLogger logger, String messageType, String messageService,
                                                TLObject payload, HeadersInternalRequestHeaderV2 header,
                                                ActionFetchMessageTypeMessageTypeTypeDef redisMessageType,
                                                String messageProcessingId,
                                                long messageProcessingStartedTime, String s3MessageKey,
                                                String destinationTLRegion, String originatingTLRegion,
                                                PartitionGroupConfiguration partitionGroupConfiguration,
                                                Optional<TranslateClient> translateClient,
                                                List<MessageStackEntry> stack,
                                                MessageRequestDetail messageRequestDetail,
                                                String transactionObjectId,
                                                MessageRetrialConfiguration retryConfig, String parentProcessingId,
                                                MPFS3TagFile mpfs3TagFile)
            throws MPFIllegalArgumentException {
        long timeNow = MessageUtils.getTimeNow();
        if (null == stack) {
            stack = new ArrayList<>();
        }
        Message newMessage = MessageUtils.createNewMessage(stack, header, logger, parentProcessingId);
        return newMessage.withS3Details(newMessage.getS3Details().withRequestDetails(messageRequestDetail))
                .withS3MessageKey(s3MessageKey)
                .withS3MessageFile(messageProcessingId)
                .withPartitionGroupConfiguration(createPartitionGroupConfigurationForResponse(messageRequestDetail,
                        partitionGroupConfiguration, s3MessageKey, logger))
                .withMpfS3TagFile(mpfs3TagFile)
                //All BaseMessageDetail setters below this line
                .withMessageProcessingId(messageProcessingId)
                .withMessageType(messageType)
                .withMessageService(messageService)
                .withStepName(null)
                .withMessagePublishedTime(timeNow)
                .withMessageProcessingStartedTime(messageProcessingStartedTime)
                .withPaused(false)
                .withTransactionObjectId(transactionObjectId)
                .withDestinationTLRegion(destinationTLRegion)
                .withOriginatingTLRegion(originatingTLRegion)
                .withContextVariables(new HashMap<>())
                .withMessageClass(redisMessageType.getMessageClass())
                .withPayloadSchemaName(redisMessageType.getPayloadSchemaName())
                .withPayload(MessageUtils.getPayload(logger, payload, "sendRequest", translateClient))
                .withTotalMessageSize(0L)
                .withRetrialConfiguration(retryConfig)
                .withMessageState(MPFMessageState.COMPLETED);
    }

    /**
     * Create partition group configuration for response based on the request message.
     * Log a warning if the specified partition group config for a response is different from what will be used.
     *
     * @param requestDetail            The details for the corresponding request message.
     * @param configFromHandlerReturn  The response partition group configuration from the message handler return.
     * @param logger                   Logger to log warning if specified config is different from what will be used.
     * @return Partition group configuration to use for response message.
     */
    private static PartitionGroupConfiguration createPartitionGroupConfigurationForResponse(
            MessageRequestDetail requestDetail, PartitionGroupConfiguration configFromHandlerReturn,
            String messageKey, ContextLogger logger) {
        PartitionGroupConfiguration responseConfig = Optional.ofNullable(requestDetail)
                .map(MessageRequestDetail::getRequestPartitionGroupConfiguration)
                .map(pgConfig -> new PartitionGroupConfiguration()
                        .withPartitionGroupName(pgConfig.getResponsePartitionGroupName())
                        .withPartitionKey(pgConfig.getResponsePartitionKey()))
                .orElse(new PartitionGroupConfiguration());

        if (Objects.nonNull(configFromHandlerReturn)
                && (willIgnoreProvidedValue(configFromHandlerReturn.getPartitionGroupName(),
                responseConfig.getPartitionGroupName())
                || willIgnoreProvidedValue(configFromHandlerReturn.getPartitionKey(),
                responseConfig.getPartitionKey()))) {
            logger.warn("Response message {} was specified with partition group '{}' and partition key '{}', but "
                            + "those will be ignored and it will be published with partition group '{}' and partition "
                            + "key '{}' as determined by the request message's partition group configuration.",
                    messageKey, configFromHandlerReturn.getPartitionGroupName(),
                    configFromHandlerReturn.getPartitionKey(), responseConfig.getPartitionGroupName(),
                    responseConfig.getPartitionKey());
        }
        return responseConfig;
    }

    /**
     * Return true if a string was provided but is not equal to stringToUse.
     *
     * @param providedString String provided by message handler
     * @param stringToUse    String that will be used instead of providedString
     * @return True if providedString is not null and not equal to stringToUse. False otherwise
     */
    private static boolean willIgnoreProvidedValue(String providedString, String stringToUse) {
        return Objects.nonNull(providedString) && !StringUtils.equals(providedString, stringToUse);
    }

    /**
     * Gets the message service from stack for decider and activity responses
     *
     * @param message - Message
     * @return message service from top of stack
     */
    public static String getMessageServiceFromStack(Message message) {
        return getLatestMessageStackEntry(message).getMessageService();
    }

    /**
     * Gets the latest stack entry from stack
     *
     * @param message Message with stack to get latest entry from
     * @return null if empty else message stack entry from top of stack
     */
    public static MessageStackEntry getLatestMessageStackEntry(Message message) {
        List<MessageStackEntry> stack = message.getStack();
        if (CollectionUtils.isEmpty(stack)) {
            return null;
        }
        return stack.get(stack.size() - 1);
    }

    /**
     * Get the parent processing id for the message with the given stack as the processing id of the latest entry.
     *
     * @param stack Message stack of message to determine parentProcessingId for
     * @return Optional of parentProcessingId for message with given stack.
     */
    public static Optional<String> getParentProcessingId(List<MessageStackEntry> stack) {
        if (CollectionUtils.isEmpty(stack)) {
            return Optional.empty();
        }
        return Optional.ofNullable(stack.get(stack.size() - 1).getMessageProcessingId());
    }

    /**
     * Update the processNetworkId if it has been changed via messageOptions.
     *
     * @param header         Request Headers Internal
     * @param messageOptions Message Options object
     */
    public static void updateProcessNetworkIdIfNeeded(HeadersInternalRequestHeaderV2 header,
                                                      MessageOptions messageOptions) {
        if (null != messageOptions.getHeadersOverride()
                && StringUtils.isNotBlank(messageOptions.getHeadersOverride().getProcessNetworkId())) {
            header.setProcessNetworkId(messageOptions.getHeadersOverride().getProcessNetworkId());
        }
    }

    /**
     * Update the businessObject if it has been changed via messageOptions.
     *
     * @param header         Request Headers Internal
     * @param messageOptions Message Options object
     */
    public static void updateBusinessObjectIfNeeded(HeadersInternalRequestHeaderV2 header,
                                                      MessageOptions messageOptions) {
        if (Objects.isNull(messageOptions.getHeadersOverride())) {
            return;
        }
        String businessObject = messageOptions.getHeadersOverride().getBusinessObject();
        if (Objects.isNull(businessObject)) {
            return;
        }
        businessObject = StringUtils.defaultIfBlank(businessObject, null);
        header.setBusinessObject(businessObject);
    }


    /**
     * Populate the retry configuration with default values if none are specified.
     *
     * @param messageOptions message options object to set defaults on, allowed to be null.
     * @return the original messageOptions object or a newly instantiated one if input was null.
     */
    public static MessageOptions populateRetrialDefaultsIfNeeded(MessageOptions messageOptions) {
        if (messageOptions == null) {
            messageOptions = new MessageOptions();
        }
        messageOptions.setRetrialConfiguration(createRetrialConfigurationIfNeeded(
                messageOptions.getRetrialConfiguration()));
        return messageOptions;
    }

    /**
     * Create and adjust the passed retrial configuration, setting default values and correcting out of bounds values
     * as needed.
     *
     * @param retrialConfiguration the retrial configuration object to adjust, may be null
     * @return the adjusted retrial configuration
     */
    public static MessageRetrialConfiguration createRetrialConfigurationIfNeeded(MessageRetrialConfiguration
                                                                                         retrialConfiguration) {
        if (null == retrialConfiguration) {
            return validateAndCreateRetrialConfiguration(0L, 0);
        }
        return validateAndCreateRetrialConfiguration(retrialConfiguration.getParkBackOffInSeconds(),
                retrialConfiguration.getMaxRetryCount());
    }

    /**
     * Create and adjust the passed retrial configuration, setting default values and correcting out of bounds values
     * as needed.
     *
     * @param parkBackOffSeconds the park back off time, must be > 0
     * @param maxRetryCount      the retry count, must be > 0.
     * @return the retrial configuration
     */
    public static MessageRetrialConfiguration validateAndCreateRetrialConfiguration(Long parkBackOffSeconds,
                                                                         Integer maxRetryCount) {
        MessageRetrialConfiguration retrialConfiguration = new MessageRetrialConfiguration();
        retrialConfiguration.setParkBackOffInSeconds((parkBackOffSeconds != null && parkBackOffSeconds > 0)
                ? parkBackOffSeconds
                : EnvironmentUtils.getDefaultParkMessageBackoffSeconds());
        retrialConfiguration.setMaxRetryCount((maxRetryCount != null && maxRetryCount > 0)
                ? maxRetryCount
                : EnvironmentUtils.getDefaultParkMessageMaxRetryCount());
        return retrialConfiguration;

    }

    /**
     * Validate the publish fact request
     *
     * @param messageType - message type
     * @param payload     - payload
     * @return Completable
     */
    public static Completable validatePublishFactRequest(String messageType, TLObject payload) {
        if (StringUtils.isEmpty(messageType)) {
            String errMsg = String.format("Empty messageType: %s", messageType);
            return Completable.error(new MPFBadRequestException(errMsg));

        } else if (payload == null) {
            return Completable.error(new MPFBadRequestException("Empty payload"));

        }
        return MPFConfigRetriever.getInstance()
                .getConfigForMessageType(messageType)
                .ignoreElement();
    }

    /**
     * Validate Message object that required fields are present.
     *
     * @param message Message object to validate
     * @return Completable
     */
    public static Completable validateMessage(Message message) {
        if (Objects.isNull(message.getMessageClass())) {
            return Completable.error(new MPFBadRequestException("Message class cannot be null"));
        }
        if (StringUtils.isBlank(message.getMessageProcessingId())) {
            return Completable.error(new MPFBadRequestException("messageProcessingId is blank"));
        }
        if (Objects.isNull(message.getPayload()) || StringUtils.isBlank(message.getMessageType())
                || StringUtils.isBlank(message.getPayloadSchemaName())) {
            return Completable.error(new MPFBadRequestException("messageType, payloadSchemaName, or payload is empty"));
        }
        if (message.getStack() != null && !messageStackContainsRequiredFields(message.getStack())) {
            return Completable.error(new MPFBadRequestException("messageProcessingId, messageType, or messageService"
                    + " is missing from a stack entry"));
        }
        if ((message.getMessageClass().isRequest || message.getMessageClass().equals(MPFMessageClass.ERROR_RESPONSE))
                && (Objects.isNull(message.getRetrialConfiguration())
                || message.getRetrialConfiguration().getParkBackOffInSeconds() <= 0
                || message.getRetrialConfiguration().getMaxRetryCount() <= 0)) {
            return Completable.error(new MPFBadRequestException("retrialConfiguration must be present with positive "
                    + "values for request and error response messages"));
        }
        if (message.getMessageClass() != MPFMessageClass.FACT) {
            return validateMessageService(message.getMessageService(), message.getMessageType(),
                    message.getMessageClass());
        }
        return Completable.complete();
    }

    /**
     * Validated that the given message type has message class.
     *
     * @param messageType Given message type to validate
     * @return Completable
     */
    public static Single<ActionFetchMessageTypeMessageTypeTypeDef> validateMessageType(
            ActionFetchMessageTypeMessageTypeTypeDef messageType) {
        if (Objects.isNull(messageType.getMessageClass())) {
            return Single.error(new MPFBadRequestException(String.format(GlobalConstants.MESSAGE_CLASS_MISSING,
                    messageType.getMessageTypeFqn())));
        } else {
            return Single.just(messageType);
        }
    }

    /**
     * Validate that the given message service is non-empty and is of the correct type for the given message class.
     *
     * @param messageService Message service to validate.
     * @param messageType    Message type which determined message class.
     * @param messageClass   Message class to determine expected message service type.
     * @return Completable
     */
    private static Completable validateMessageService(String messageService, String messageType,
                                                      MPFMessageClass messageClass) {
        if (StringUtils.isEmpty(messageService)) {
            return Completable.error(new MPFBadRequestException("messageService is empty"));
        } else {
            return MPFConfigRetriever.getInstance().getConfigForMessageService(messageService)
                    .flatMapCompletable(redisMessageService -> {
                        if (messageClass.equals(MPFMessageClass.ACTIVITY_REQUEST)
                                && !redisMessageService.getMessageServiceType().equals(ACTIVITY_MESSAGE_SERVICE_TYPE)) {
                            return Completable.error(new MPFBadRequestException(String.format("Message service %s to"
                                    + " send message is not valid, should be activity message service for"
                                    + " activity request message type %s", messageService, messageType)));
                        } else if (isDeciderMessageClass(messageClass)
                                && !redisMessageService.getMessageServiceType().equals(DECIDER_MESSAGE_SERVICE_TYPE)) {
                            return Completable.error(new MPFBadRequestException(String.format("Message service %s "
                                    + "to send message is not valid, should be decider message service for "
                                    + "%s message type %s", messageService, messageClass, messageType)));
                        }
                        return Completable.complete();
                    });
        }
    }

    /**
     * Validate that any message stack entries that exist contain required fields.
     *
     * @param messageStack Message stack to validate
     * @return True if all message stack entries contain required fields, false otherwise.
     */
    private static boolean messageStackContainsRequiredFields(List<MessageStackEntry> messageStack) {
        return messageStack.stream().allMatch(messageStackEntry ->
                StringUtils.isNotBlank(messageStackEntry.getMessageProcessingId())
                        && StringUtils.isNotBlank(messageStackEntry.getMessageType())
                        && StringUtils.isNotBlank(messageStackEntry.getMessageService()));
    }

    /**
     * Validate the messageOptions object is not null and does not have an invalid destination region.
     *
     * @param messageOptions     MessageOptions to validate.
     * @param availableTlRegions Available TL regions to validate specified destination region
     * @param logger             Context logger
     * @throws MPFIllegalArgumentException Exception thrown if the message options is not as expected
     */
    public static void validateMessageOptions(MessageOptions messageOptions, List<String> availableTlRegions,
                                              ContextLogger logger) throws MPFIllegalArgumentException {
        if (null == messageOptions) {
            throw new MPFIllegalArgumentException("messageOptions cannot be null");
        }
        Optional<String> destinationRegion = MultiRegionMessageUtils.getDestinationTLRegion(messageOptions);
        if (destinationRegion.isPresent() && !availableTlRegions.contains(destinationRegion.get())) {
            if (CollectionUtils.isEmpty(availableTlRegions)) {
                logger.warn("No available TL regions were found, bypassing destination region validation.");
            } else {
                throw new MPFIllegalArgumentException(String.format(INVALID_DESTINATION_REGION,
                        destinationRegion.get()));
            }
        }
    }

    /**
     * Validate the messageOptions object is not null and does not have an invalid destination region.
     *
     * @param messageOptions Config options for message
     * @param logger         Context Logger
     * @return Completable
     */
    public static Completable validateMessageOptions(MessageOptions messageOptions, ContextLogger logger) {
        return MultiRegionMessageUtils.getAvailableTLRegions(logger)
                .flatMapCompletable(regions -> Completable.fromAction(() ->
                        validateMessageOptions(messageOptions, regions, logger)));
    }

    /**
     * Get the payload to update for presigned urls for an outgoing message.
     * This may be a nested/encoded field, such as for timers.
     *
     * @param message Message to get payload to update for.
     * @return Single pair of the payload to update as a generic object and its payloadSchemaName
     */
    public static Single<Pair<GenericTLObject, String>> getPayloadToUpdateForOutgoingMessage(Message message) {
        return message.getPayloadSchemaName().startsWith(TIMER_MESSAGE_PAYLOAD_SCHEMA)
                ? Json.IMPL.decodeValueRelaxed(message.getPayload(), MessageServiceManagerTimerMessagePayloadV5.class)
                .toSingle()
                .flatMap(timerPayload -> getMessageType(timerPayload.getData().getMessageType())
                        .flatMap(messageType -> getNestedPayloadToUpdateForMessage(timerPayload.getData().getPayload(),
                                messageType.getPayloadSchemaName())))
                : getNestedPayloadToUpdateForMessage(message.getPayload(), message.getPayloadSchemaName());
    }

    /**
     * Update any non-blank presigned url fields for the payload of an outgoing message.
     *
     * @param message     Outgoing message with payload to update.
     * @param context     TL Context
     * @param mpfS3Helper Helper for MPF S3 ops
     * @return Single of updated message.
     */
    public static Single<Message> updateMessagePayloadForOutgoingMessage(Message message,
                                                                         TLContext context,
                                                                         MPFS3Helper mpfS3Helper) {
        return getPayloadToUpdateForOutgoingMessage(message)
                .flatMap(payloadToUpdateAndSchemaName -> MPFPayloadScanner.getInstance()
                        .getPreSignedUrlFields(new EventClientHolder(context), payloadToUpdateAndSchemaName.getRight())
                        .flatMap(urlFields -> {
                            context.log().debug(() -> "Found presignedUrl fields " + urlFields + " for "
                                    + "payloadSchemaName " + payloadToUpdateAndSchemaName.getRight());
                            Map<String, Object> payloadMap = Json.IMPL.getMapper()
                                    .convertValue(payloadToUpdateAndSchemaName.getLeft(), new TypeReference<>() {});
                            return mpfS3Helper.copyPresignedUrlsToMPFS3Location(urlFields,
                                            payloadMap, payloadToUpdateAndSchemaName.getRight(), message, context.log())
                                    .andThen(Single.defer(() ->
                                            Single.just(Json.IMPL.getMapper().writeValueAsString(payloadMap))));
                        })).flatMap(updatedPayload -> getUpdatedPayloadForOutgoingMessage(message, updatedPayload)
                        .map(message::withPayload));
    }

    /**
     * Get the full message payload with the payload updated for the presigned urls for an outgoing message.
     *
     * @param message             Outgoing message to get updated payload for.
     * @param updatedInnerPayload Updated payload. Maybe a nested field in the message payload, such as for timers.
     * @return Single of updated message payload.
     */
    public static Single<String> getUpdatedPayloadForOutgoingMessage(Message message, String updatedInnerPayload) {
        return message.getPayloadSchemaName().startsWith(TIMER_MESSAGE_PAYLOAD_SCHEMA)
                ? Json.IMPL.decodeValueRelaxed(message.getPayload(), MessageServiceManagerTimerMessagePayloadV5.class)
                .toSingle()
                .flatMap(timerPayload ->
                    getMessageType(timerPayload.getData().getMessageType())
                            .flatMap(messageType -> updateNestedPayloadForMessage(timerPayload.getData().getPayload(),
                                            messageType.getPayloadSchemaName(), updatedInnerPayload))
                            .flatMap(updatedPayload -> {
                                timerPayload.getData().setPayload(updatedPayload);
                                return Json.encode(timerPayload).toSingle();
                            })
                )
                : updateNestedPayloadForMessage(message.getPayload(), message.getPayloadSchemaName(),
                updatedInnerPayload);
    }

    /**
     * Get the payload to update for presigned urls for an incoming message.
     * This may be a nested/encoded field, such as for error messages.
     *
     * @param payload           Payload to update for presignedUrls.
     * @param payloadSchemaName Paylaod schema name for payload.
     * @return Single pair of the payload to update as a generic object and its payloadSchemaName
     */
    public static Single<Pair<GenericTLObject, String>> getNestedPayloadToUpdateForMessage(
            String payload, String payloadSchemaName) {
        return payloadSchemaName.startsWith(ERROR_MESSAGE_PAYLOAD_SCHEMA)
                ? Json.IMPL.decodeValueRelaxed(payload, EnvironmentManagerMpfErrorPayloadV2.class)
                        .toSingle().flatMap(errorPayload ->
                        getMessageType(errorPayload.getData().getInitiatingMessageType())
                                .flatMap(messageType -> {
                                    Optional<String> initiatingPayload = Optional.ofNullable(errorPayload.getData())
                                            .map(Data::getInitiatingPayload);
                                    if (initiatingPayload.isPresent()) {
                                        return getNestedPayloadToUpdateForMessage(
                                                errorPayload.getData().getInitiatingPayload(),
                                                messageType.getPayloadSchemaName());
                                    } else {
                                        return Json.IMPL.decodeValueRelaxed(payload, GenericTLObject.class)
                                                .map(payloadObject -> Pair.of(payloadObject, payloadSchemaName))
                                                .toSingle();
                                    }
                                }))
                : Json.IMPL.decodeValueRelaxed(payload, GenericTLObject.class)
                .map(payloadObject -> Pair.of(payloadObject, payloadSchemaName)).toSingle();
    }

    /**
     * Get the payload to update for presigned urls for an incoming message.
     * This may be a nested/encoded field, such as for error messages.
     * Nest errors may also contain presignedUrls in the initiating payload to be updated.
     *
     * @param payload           Payload to update for presignedUrls.
     * @param payloadSchemaName Paylaod schema name for payload.
     * @param logger            logger to use
     * @param mpfs3Helper       Helper for s3 ops
     * @return Single pair of the payload to update as a generic object and its payloadSchemaName
     */
    public static Single<Pair<GenericTLObject, String>> getPayloadToUpdateForForwardingMessage(
            String payload, String payloadSchemaName, ContextLogger logger, MPFS3Helper mpfs3Helper) {
        return payloadSchemaName.startsWith(FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX)
                ? Json.IMPL.decodeValueRelaxed(payload, ForwardingOutboundMpfMessageV1.class).toSingle()
                        .flatMap(forwardingPayload ->  {
                            if (null != forwardingPayload.getData().getAppS3Message()) {
                                return Single.just(forwardingPayload.getData().getAppS3Message());
                            } else {
                                // Use presignedUrl to retrieve message file
                                return mpfs3Helper.getMPFMessageFromS3Transfer(
                                        forwardingPayload.getData().getPresignedS3MessageFile(), logger);
                            }
                        })
                        .flatMap(messageString -> Json.IMPL.decodeValueRelaxed(messageString, Message.class)
                                .toSingle().flatMap(message ->
                                        getPayloadToUpdateForForwardingMessage(message.getPayload(),
                                                message.getPayloadSchemaName(), logger, mpfs3Helper)))
                // Nested payloads may be errors that need updating.
                : getNestedPayloadToUpdateForMessage(payload, payloadSchemaName);
    }

    /**
     * Get the full message payload with the payload updated for the presigned urls for an incoming message.
     *
     * @param payload             Payload to update for presignedUrls.
     * @param payloadSchemaName   Payload schema name for payload.
     * @param updatedInnerPayload Updated payload. Maybe a nested field in the payload, such as for error messages.
     * @return Updated message payload.
     */
    public static Single<String> updateNestedPayloadForMessage(String payload,
                                                               String payloadSchemaName,
                                                               String updatedInnerPayload) {
        return payloadSchemaName.startsWith(ERROR_MESSAGE_PAYLOAD_SCHEMA)
                ? Json.IMPL.decodeValueRelaxed(payload, EnvironmentManagerMpfErrorPayloadV2.class)
                        .toSingle().flatMap(errorPayload ->
                                getMessageType(
                                        errorPayload.getData().getInitiatingMessageType())
                                .flatMap(messageType -> updateNestedPayloadForMessage(
                                        errorPayload.getData().getInitiatingPayload(),
                                        messageType.getPayloadSchemaName(), updatedInnerPayload))
                                .flatMap(updatedInitiatingPayload -> {
                                    errorPayload.getData().setInitiatingPayload(updatedInitiatingPayload);
                                    return Json.encode(errorPayload).toSingle();
                                }))
                : Single.just(updatedInnerPayload);
    }

    /**
     * Get the full message payload with the payload updated for the presigned urls for an incoming message.
     *
     * @param payload             Payload to update for presignedUrls.
     * @param payloadSchemaName   Paylaod schema name for payload.
     * @param updatedInnerPayload Updated payload. May be a nested field in the payload, such as for error messages.
     * @param contextLogger       logger to use
     * @param mpfS3Helper         Helper for s3 ops
     * @return Updated message payload.
     */

    public static Single<String> getUpdatedPayloadForForwardingMessage(String payload,
                                                                     String payloadSchemaName,
                                                                     String updatedInnerPayload,
                                                                     ContextLogger contextLogger,
                                                                     MPFS3Helper mpfS3Helper) {
        return payloadSchemaName.startsWith(FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX)
                ? Json.IMPL.decodeValueRelaxed(payload, ForwardingOutboundMpfMessageV1.class).toSingle()
                        .flatMap(forwardingPayload -> forwardingPayload.getData().getAppS3Message()
                                != null ? Single.just(forwardingPayload.getData().getAppS3Message())
                                .flatMap(messageStr -> getUpdatedForwardingPayload(forwardingPayload,
                                        messageStr, updatedInnerPayload, mpfS3Helper,
                                        contextLogger, true))
                                : mpfS3Helper.getMPFMessageFromS3Transfer(forwardingPayload.getData()
                                .getPresignedS3MessageFile(), contextLogger)
                                .flatMap(messageStr -> getUpdatedForwardingPayload(forwardingPayload,
                                        messageStr, updatedInnerPayload, mpfS3Helper,
                                        contextLogger, false)))
                : updateNestedPayloadForMessage(payload, payloadSchemaName, updatedInnerPayload);
    }

    /**
     * Updates Payload on Forwarding message with presignedUrls then re-encodes forwarding message.
     *
     * @param forwardingPayload     forwarding payload to update
     * @param messageString         message contained on the forwarding payload
     * @param updatedInnerPayload   updated payload of message from forwarding payload
     * @param mpfS3Helper           Helper for s3 ops
     * @param contextLogger         logger to use
     * @param isAppS3Message        true if message is encoded on Forwarding messaage.
     * @return  Single of updated encoded fowarding message.
     */
    private static Single<String> getUpdatedForwardingPayload(ForwardingOutboundMpfMessageV1 forwardingPayload,
                                                              String messageString, String updatedInnerPayload,
                                                              MPFS3Helper mpfS3Helper, ContextLogger contextLogger,
                                                              boolean isAppS3Message) {
        return Json.IMPL.decodeValueRelaxed(messageString, Message.class).toSingle()
                .flatMap(message -> getUpdatedPayloadForForwardingMessage(message.getPayload(),
                        message.getPayloadSchemaName(), updatedInnerPayload, contextLogger, mpfS3Helper)
                        .flatMap(updatedPayload -> isAppS3Message
                                ? Json.encode(message.withPayload(updatedPayload))
                                .flatMap(updatedMsg -> Json.encode(forwardingPayload
                                        .withData(forwardingPayload.getData()
                                                .withAppS3Message(updatedMsg)))).toSingle()
                                : Json.encode(message.withPayload(updatedPayload)).toSingle()
                                .flatMapCompletable(messageStr -> mpfS3Helper
                                        .putObjectAsBytes(MessageKeyUtils.createS3TransferMessageKeyForSelf(message),
                                        messageStr.getBytes(),
                                        S3TypeEnum.TRANSFER))
                                .andThen(Single.defer(() -> Json.encode(forwardingPayload).toSingle()))));
    }

    /**
     * Get the fqn for a given messageType.  Currently, this method only replaces the version-free decider error
     * message type with a versioned one, and returns the passed-in parameter unaltered otherwise.
     *
     * @param messageType Message type to get FQN for.
     * @return Given message type or message type appended with version suffix for error response message type.
     */
    public static String getMessageTypeFqn(String messageType) {
        return messageType.contains(MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE)
                ? MPFErrorHandlingUtil.getMPFDeciderErrorMessageTypeFQN()
                : messageType;
    }

    /**
     * Get the first 2 characters from the GUID portion of a message processing ID.
     *
     * @param messageProcessingId ID to get characters from. GUID is always last 36 characters of the ID
     * @return String GUID
     */
    public static String getGuidFirst2CharsFromId(String messageProcessingId) {
        int strLength = messageProcessingId.length();
        return StringUtils.substring(messageProcessingId, strLength - 36, strLength - 34);
    }

    /**
     * Check whether a messageClass is for decider
     *
     * @param messageClass - message class
     * @return whether is decider message class or not
     */
    public static boolean isDeciderMessageClass(MPFMessageClass messageClass) {
        return MPFMessageClass.ACTIVITY_RESPONSE.equals(messageClass)
                || MPFMessageClass.DECIDER_RESPONSE.equals(messageClass)
                || MPFMessageClass.ERROR_RESPONSE.equals(messageClass)
                || MPFMessageClass.DECIDER_REQUEST.equals(messageClass)
                || MPFMessageClass.TRANSACTION_RESPONSE.equals(messageClass);
    }

    /**
     * Check whether a messageClass is for message flow
     *
     * @param messageClass - message class
     * @return whether is message flow message class or not
     */
    public static boolean isTransactionWorkflowClass(MPFMessageClass messageClass) {
        return MPFMessageClass.TRANSACTION_REQUEST.equals(messageClass)
                || MPFMessageClass.TRANSACTION_RESPONSE.equals(messageClass);
    }

    /**
     * Get a SingleMessage with statically defined error payload.
     *
     * @param singleMessage Generic SingleMessage to build from
     * @param messageV2     Intermediate message to build from
     * @return Single of SingleMessage of error payload
     */
    public static Single<SingleMessage<EnvironmentManagerMpfErrorPayloadV2>> getSingleErrorMessage(
            SingleMessage singleMessage,
            MPFIntermediateMessageV2 messageV2) {
        return Single.fromCallable(() -> singleMessage.getPayload() instanceof EnvironmentManagerMpfErrorPayloadV2)
                .flatMap(isLatestPayload -> {
                    SingleMessage<EnvironmentManagerMpfErrorPayloadV2> singleErrorMessage;
                    if (isLatestPayload) {
                        singleErrorMessage = (SingleMessage<EnvironmentManagerMpfErrorPayloadV2>) singleMessage;
                        return Single.just(singleErrorMessage);
                    } else {
                        return Json.convertValue(singleMessage.getPayload(), EnvironmentManagerMpfErrorPayloadV2.class)
                                .toSingle()
                                .map(updatedPayload -> new SingleMessageImpl<>(messageV2, updatedPayload));
                    }
                });
    }

    /**
     * Get the first 2 and last part of the license plate and remove the rest.
     *
     * @param contextLogger logger
     * @param licensePlate  the full license plate
     * @return trimmed license plate with only the first 2 and last call from original
     */
    public static String trimLicensePlate(ContextLogger contextLogger, String licensePlate) {
        if (StringUtils.isEmpty(licensePlate)) {
            contextLogger.error("Error: Trying to trim null license plate");
            return "";
        }
        String[] licenseParts = licensePlate.split(LICENSE_PLATE_DELIMITER);
        if (licenseParts.length < 5) {
            return licensePlate;
        }
        String trimmed = String.join(LICENSE_PLATE_DELIMITER, licenseParts[0], licenseParts[1],
                licenseParts[licenseParts.length - 1]);
        contextLogger.info(String.format("Trimmed the license plate from %s to %s", licensePlate, trimmed));
        return trimmed;
    }

    /**
     * Trim the license plate from a message before uploading/publishing it.
     *
     * @param payloadBase   MPF Payload Base
     * @param moduleContext Module Context
     * @param contextLogger Context Logger
     * @return Message with trimmed license plate
     */
    public static Message trimLicensePlateIfNeeded(MPFPayloadBase payloadBase, ModuleContext moduleContext,
                                                   ContextLogger contextLogger) {
        Message message = (Message) payloadBase;
        HeadersInternalRequestHeaderV2 headers = message.getContext().getHeaders();
        if (StringUtils.isEmpty(headers.getLicensePlate())) {
            contextLogger.error("Error: message with processing id {} has null license plate",
                    message.getMessageProcessingId());
            return message;
        }
        trimLicensePlateIfNeeded(headers, moduleContext, contextLogger);
        return message;
    }

    /**
     * Trim the license plate from headers if it has more than the maximum number of segments.
     *
     * @param header        Header with license plate
     * @param moduleContext Module Context
     * @param contextLogger Context Logger
     */
    public static void trimLicensePlateIfNeeded(HeadersInternalRequestHeaderV2 header, ModuleContext moduleContext,
                                                   ContextLogger contextLogger) {
        if (StringUtils.isEmpty(header.getLicensePlate())) {
            contextLogger.error("Error: header with fromMethod {} and stack {} has null license plate",
                    header.getFromMethod(), header.getStack());
            return;
        }
        int maxLpSegments =  MapUtils.getInteger(moduleContext.getConfigMap(), MAX_NUMBER_OF_LICENSE_PLATE_SEGMENTS,
                MAX_NUM_OF_LP_SEGMENTS_DEFAULT);
        String[] segments = header.getLicensePlate().split(LICENSE_PLATE_DELIMITER);
        if (maxLpSegments < segments.length) {
            String trimmedLicensePlate = Arrays.stream(segments)
                    .limit(maxLpSegments)
                    .collect(Collectors.joining(LICENSE_PLATE_DELIMITER));
            contextLogger.warn("License plate has more than {} segments. It has been truncated to {} and will not "
                    + "grow any larger", maxLpSegments, trimmedLicensePlate);
            header.setLicensePlate(trimmedLicensePlate);
        }
    }

    /**
     * Trim the stack to only include the last 5 entries. Most policy verification look back up to last 5 entries.
     * <a href="https://bitbucket.org/tracelinkinc/vl-kernel/pull-requests/1139/integration-tl-25053-mpf-optimizes-kafka#comment-477202032">
     *     PR comment about removing the stack
     * </a>
     *
     * @param contextLogger logger
     * @param stack         original stack
     * @return trimmed stack with last 5 entries from original stack
     */
    public static Map<String, Object> trimStack(ContextLogger contextLogger, Map<String, Object> stack) {
        int lastEntryNum = Optional.ofNullable(stack).map(stackMap -> stackMap.size() - 1).orElse(0);
        if (lastEntryNum <= 4) {
            return stack;
        }

        Map<String, Object> updatedStack = new HashMap<>();

        int firstNewEntry = lastEntryNum - 4;
        for (int i = firstNewEntry; i <= lastEntryNum; i++) {
            updatedStack.put(String.valueOf(i - firstNewEntry), stack.get(String.valueOf(i)));
        }
        contextLogger.debug(String.format("Cut the stack (%s) to only include last 5 entries: %s",
                stack, updatedStack));
        return updatedStack;
    }

    /**
     * Retrieve the partition group name from kafka record key
     *
     * @param record Kafka record
     * @return partition group name
     */
    public static String getPartitionGroupNameFromKafkaKey(KafkaConsumerRecord<String, String> record) {
        return Json.decodeValue(record.key(), PartitionGroupConfiguration.class)
                .map(pgConfig -> Objects.nonNull(pgConfig.getPartitionGroupName())
                        ? pgConfig.getPartitionGroupName()
                        : DEFAULT_PARTITION_GROUP)
                .orElse(DEFAULT_PARTITION_GROUP);
    }

    /**
     * Update the contextual owner in updated header for a given response message
     * to restore the original contextual owner when the corresponding request was sent
     *
     * @param mpfIntermediateMessage Message with headers to update
     */
    public static void updateContextualOwnerForResponseMessage(MPFIntermediateMessageV2 mpfIntermediateMessage) {
        Optional<String> originalContextOwner = mpfIntermediateMessage.getOriginalContextualOwner();

        if (originalContextOwner.isEmpty()) {
            return;
        }

        if (Objects.isNull(mpfIntermediateMessage.getUpdatedHeader())) {
            mpfIntermediateMessage.setUpdatedHeader(InternalHeadersUtils.cloneHeaders(
                    mpfIntermediateMessage.getMessage().getContext().getHeaders()));
        }

        String currentContextOwner = mpfIntermediateMessage.getUpdatedHeader().getContextualOwner();

        if (!StringUtils.equals(currentContextOwner, originalContextOwner.get())) {
            mpfIntermediateMessage.getContextLogger()
                    .debug("Updating Contextual Owner from {} to {}",
                            currentContextOwner, originalContextOwner.get());
            mpfIntermediateMessage.getUpdatedHeader().setContextualOwner(originalContextOwner.get());
        }
    }

    /**
     * Update the Authz token in updated header for a given response message
     * to restore the original Authz token when the corresponding request was sent
     *
     * @param mpfIntermediateMessage Message with headers to update
     */
    public static void updateAuthzTokenForResponseMessage(MPFIntermediateMessageV2 mpfIntermediateMessage) {
        Optional<String> originalAuthzToken = mpfIntermediateMessage.getOriginalAuthzToken();

        if (originalAuthzToken.isEmpty()) {
            return;
        }

        if (Objects.isNull(mpfIntermediateMessage.getUpdatedHeader())) {
            mpfIntermediateMessage.setUpdatedHeader(InternalHeadersUtils.cloneHeaders(
                    mpfIntermediateMessage.getMessage().getContext().getHeaders()));
        }

        String currentAuthzToken = mpfIntermediateMessage.getUpdatedHeader().getContext().getAuthzToken();

        if (!StringUtils.equals(currentAuthzToken, originalAuthzToken.get())) {
            mpfIntermediateMessage.getContextLogger()
                    .debug("Updating Authz token from {} to {}",
                            currentAuthzToken, originalAuthzToken.get());
            mpfIntermediateMessage.getUpdatedHeader().getContext().setAuthzToken(originalAuthzToken.get());
        }
    }

    /**
     * Checks whether message file is present in S3 based on s3VersionId existing on message
     *
     * @param message Message
     * @return boolean indicating whether message file for given message exists in S3 or not
     */
    public static boolean doesMessageFileExistInS3(Message message) {
        return StringUtils.isNotBlank(message.getS3VersionId());
    }

    /**
     * Checks whether given string contains a UUID. Useful to find out whether it is a message processing ID or not
     *
     * @param input String to be checked
     * @return boolean indicating whether it contains a UUID
     */
    public static boolean containsUUID(String input) {
        Pattern pattern = Pattern.compile(
                "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-5][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}");
        return pattern.matcher(input).find();
    }

    /**
     * Builds a map of message processing IDs to the corresponding send-span context and message.
     * Attempts to start a send span for each message and only stores entries for successful span initialization.
     *
     * @param adapter             message adapter
     * @param messages            messages to start send spans for
     * @param openTelemetryClient OpenTelemetry client
     * @return map keyed by message processing ID with the send span context
     */
    public static Map<String, SendSpanContext> buildSendSpanContextByMessageProcessingIdMap(
            MessageAdapter adapter, List<MPFPayloadBase> messages, TLOpenTelemetryClientVertxImpl openTelemetryClient) {
        Map<String, SendSpanContext> msgProcessingIdToSpanContext = new HashMap<>();
        messages.forEach(payloadBase -> {
            Message message = (Message) payloadBase;
            startSendSpan(message, adapter, openTelemetryClient)
                    .map(spanContext -> msgProcessingIdToSpanContext.put(
                            message.getMessageProcessingId(), spanContext));
        });
        return msgProcessingIdToSpanContext;
    }

    /**
     * Builds the operation information needed for the OpenTelemetry span.
     * @param message           MPF Message
     * @param moduleContext     module context
     * @param spanOperationType Span Operation Type
     * @return Operation information for message tracing
     */
    public static TraceMessageOperationInformation buildSpanOperationInfo(
            Message message,
            ModuleContext moduleContext,
            OperationInformation.SpanOperationType spanOperationType) {

        HeadersInternalRequestHeaderV2 headers = message.getContext().getHeaders();
        String messageService = message.getMessageService();
        String messageType = message.getMessageType();
        var processingId = message.getMessageProcessingId();

        return new TraceMessageOperationInformation()
                .withSpanOperationType(spanOperationType)
                .withOperationIdentifier(messageType)
                .withMsgProcessingIdentifier(processingId)
                .withModuleName(moduleContext.getModuleName())
                .withApplicationName(moduleContext.getApplicationName())
                .withApplicationId(moduleContext.getApplicationId())
                .withDeploymentId(moduleContext.getDeploymentName())
                .withManifestId(moduleContext.getManifestId())
                .withOwnerId(headers != null && headers.getContext() != null ? headers.getContext().getOwnerId() : null)
                .withContextualOwnerId(headers != null ? headers.getContextualOwner() : null)
                .withLicensePlate(headers != null ? headers.getLicensePlate() : null)
                .withMessageService(messageService)
                .withMessageType(messageType)
                .withInternalRequestHeaders(headers);
    }

    /**
     * Initiates a span for message processing using the tracing policy derived from the message headers.
     *
     * @param openTelemetryClient  OpenTelemetry client
     * @param logger               context logger
     * @param processMessageOpInfo operation information for the span
     * @param header               internal request header
     * @return operation representing the started span, or {@code null} if span initialization fails
     */
    public static Try<TLOperation> initiateSpan(TLOpenTelemetryClientVertxImpl openTelemetryClient,
                                                ContextLogger logger,
                                                TraceMessageOperationInformation processMessageOpInfo,
                                                HeadersInternalRequestHeaderV2 header) {
        TracingPolicy tracingPolicy = Optional.ofNullable(header.getEnableTracing())
                .filter(enable -> enable)
                .map(enable -> TracingPolicy.ALWAYS)
                .orElse(TracingPolicy.PROPAGATE);
        return openTelemetryClient.sendMessage(processMessageOpInfo, tracingPolicy)
                .recover(ex -> {
                    logger.warn("Failed to initiate span. Proceeding with sending message.", ex);
                    return null;
                });
    }

    /**
     * Ends a previously started message sending span.
     *
     * @param openTelemetryClient  OpenTelemetry client
     * @param logger               context logger
     * @param operation            operation representing the span to end
     * @param processMessageOpInfo operation information for the span
     * @param exception            exception to associate with the span, if any
     * @return empty result when the span end operation completes, or {@code null} if ending the span fails
     */
    public static Try<Void> endSpan(TLOpenTelemetryClientVertxImpl openTelemetryClient,
                                    ContextLogger logger,
                                    TLOperation operation,
                                    TraceMessageOperationInformation processMessageOpInfo,
                                    Throwable exception) {
        return openTelemetryClient.endMessageSending(operation, processMessageOpInfo, exception)
                .recover(ex -> {
                    logger.warn("Failed to end span. Proceeding with sending message.", ex);
                    return null;
                });
    }

    /**
     * Starts a send span for the given message and packages the tracing metadata needed to end it later.
     *
     * @param message              message being sent
     * @param messageAdapter       message adapter
     * @param openTelemetryClient  OpenTelemetry client
     * @return send span context containing the operation info and started operation
     */
    private static Try<SendSpanContext> startSendSpan(Message message,
                                                      MessageAdapter messageAdapter,
                                                      TLOpenTelemetryClientVertxImpl openTelemetryClient) {
        ModuleContext moduleContext = messageAdapter.getModuleContext();
        TraceMessageOperationInformation opInfo = buildSpanOperationInfo(message, moduleContext, SEND_MESSAGE);

        AtomicReference<TLOperation> opRef = new AtomicReference<>();
        return initiateSpan(openTelemetryClient,
                messageAdapter.getMessageLogger(), opInfo, message.getContext().getHeaders())
                .onSuccess(opRef::set)
                .map(ign -> new SendSpanContext(opInfo, opRef.get()));
    }

    /**
     * Holder for the tracing data associated with a send span.
     */
    public static final class SendSpanContext {
        private final TraceMessageOperationInformation opInfo;
        private final TLOperation operation;

        SendSpanContext(TraceMessageOperationInformation opInfo,
                        TLOperation operation) {
            this.opInfo = opInfo;
            this.operation = operation;
        }

        public TraceMessageOperationInformation getOpInfo() {
            return opInfo;
        }

        public TLOperation getOperation() {
            return operation;
        }
    }
}
