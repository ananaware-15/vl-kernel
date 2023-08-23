/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.fasterxml.jackson.core.type.TypeReference;
import com.github.jknack.handlebars.internal.text.StringEscapeUtils;
import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.mpf.MPFConstants;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageContext;
import com.tracelink.dnp.adminutils.mpf.message.MessageRequestDetail;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.MessageS3Detail;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFHeader;
import com.tracelink.dnp.api.context.messages.MPFHistory;
import com.tracelink.dnp.api.context.messages.MPFHistoryEntry;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.messages.MPFStack;
import com.tracelink.dnp.api.context.messages.MPFStackEntry;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.messages.TLMessageFlowState;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.ActionFetchMessageServiceMessageServiceTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev2.ActionFetchMessageTypeMessageTypeTypeDef;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv3.MessageServiceManagerTimerMessagePayloadV3;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFHeaderImpl;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.history.MPFHistoryEntryImpl;
import com.tracelink.dnp.sdk.mpf.message.v1.history.MPFHistoryEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.history.MPFHistoryImpl;
import com.tracelink.dnp.sdk.mpf.message.v1.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.stack.MPFStackEntryImpl;
import com.tracelink.dnp.sdk.mpf.message.v1.stack.MPFStackEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.stack.MPFStackImpl;
import com.tracelink.dnp.sdk.mpf.message.v1.stack.MPFStackInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.PojoSchemaUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.INVALID_DESTINATION_REGION;
import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;

/**
 * Util class for message
 * Created by itopping 22Dec2021
 */
public class MessageUtils {

    public static final String KAFKA_STORAGE_PAYLOAD_SIZE_KEY = "kafkaStoragePayloadSize";
    public static int MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT = 10240;

    public static final String DECIDER_MESSAGE_SERVICE_TYPE = "decider";
    public static final String ACTIVITY_MESSAGE_SERVICE_TYPE = "activity";
    public static final String NOTIFICATION_MESSAGE_SERVICE_TYPE = "notification";
    public static final String TIMER_MESSAGE_PAYLOAD_SCHEMA = "message-service-manager:timerMessagePayload:";
    public static final String ERROR_MESSAGE_PAYLOAD_SCHEMA = "environment-manager:mpfErrorPayload:";

    private static final String AUTHZ_TOKEN_REGEX = "\"authzToken\":\"[^\"]*\"";
    private static final String AUTHZ_TOKEN_CENSOR = "\"authzToken\":\"[CENSORED]\"";
    private static final Pattern PATTERN = Pattern
            .compile("(i18n\\.(solution|app)\\.)([a-zA-Z0-9-_]+\\.)*?(i18n)", Pattern.MULTILINE);

    /**
     * Retrieves the payload schema name for a given message type.
     *
     * @param messageType message type
     * @return payload schema name
     */
    public static Single<String> getPayloadSchemaNameForMessageType(String messageType) {
        return MPFConfigRetriever.getInstance().getConfigForMessageType(messageType)
                .map(ActionFetchMessageTypeMessageTypeTypeDef::getPayloadSchemaName);
    }

    /**
     * Retrieves the message type from Redis.
     *
     * @param messageType message type name
     * @return Message type
     */
    public static Single<ActionFetchMessageTypeMessageTypeTypeDef> getMessageType(String messageType) {
        return MPFConfigRetriever.getInstance().getConfigForMessageType(messageType);
    }

    /**
     * The method to create Kafka Producer record based on MPFKafkaMessageInternal
     *
     * @param kafkaMessageInternal - MessageInternal
     * @return Single of KafkaProducerRecord
     */
    @Deprecated //TODO TLNK-39498 This is only used by MessageClientBase. Once that class is updated
    // this should be removed.
    public static Single<KafkaProducerRecord> getKafkaProducerRecord(MPFKafkaMessageInternal
                                                                             kafkaMessageInternal) {
        MPFHeaderInternal mpfHeaderInternal = kafkaMessageInternal.getMpfHeaderInternal();

        return getKafkaTopicForMessage(mpfHeaderInternal)
                .map(topic -> KafkaProducerRecord
                        .create(topic, Json.encode(kafkaMessageInternal)
                                .orElseThrow(IllegalStateException::new)));
    }

    @Deprecated
    private static Single<String> getKafkaTopicForMessage(MPFHeaderInternal mpfHeaderInternal) {
        if (mpfHeaderInternal.getMessageClass().equals(MPFMessageClass.FACT)) {
            return MPFConfigRetriever.getInstance()
                    .getConfigForMessageType(mpfHeaderInternal.getInputMessageType())
                    .map(ActionFetchMessageTypeMessageTypeTypeDef::getDefaultTopicFqn)
                    .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic);
        } else {
            return MPFConfigRetriever.getInstance()
                    .getConfigForMessageService(mpfHeaderInternal.getDestinationMessageService())
                    .map(ActionFetchMessageServiceMessageServiceTypeDef::getDefaultTopicFqn)
                    .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic);
        }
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
                ? MPFConfigRetriever.getInstance()
                .getConfigForMessageType(messageType)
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
     */
    public static String getPayload(ContextLogger logger, TLObject payloadObject, String method,
                                    Optional<TranslateClient> translateClient) {
        Try<String> payloadTry = payloadObject instanceof TLJsonObject
                ? ((TLJsonObject) payloadObject).encode()
                : Json.encode(payloadObject);

        String payload = payloadTry.onFailure(error ->
                        logger.error("Error occurred during " + method + " encoding of translated payload:", error))
                .orElseThrow(IllegalArgumentException::new);
        return translateClient.isPresent() ? translatePayloadAct(payload, translateClient.get()) : payload;
    }

    /**
     * The method to create HeadersInternalRequestHeaderV2 based on DNP message header.
     *
     * @param messageInternal - Internal Kafka message
     * @param moduleContext   - Module context
     * @return HeadersInternalRequestHeaderV2
     */
    public static HeadersInternalRequestHeaderV2 getHeadersFromMessage(MPFKafkaMessageInternal messageInternal,
                                                                       ModuleContext moduleContext) {
        return getHeadersFromMessage(
                messageInternal.getDnpMessageHeaderInternal(),
                messageInternal.getMpfHeaderInternal(),
                moduleContext, StringUtils.EMPTY);
    }

    /**
     * The method to create HeadersInternalRequestHeaderV2 based on DNP message header.
     *
     * @param dnpMessageHeaderInternal - dnp message header
     * @param mpfHeaderInternal        - MPF header
     * @param moduleContext            - module context
     * @param messageServiceAndType    - handler service and type
     * @return HeadersInternalRequestHeaderV2
     */
    private static HeadersInternalRequestHeaderV2 getHeadersFromMessage(
            DNPMessageHeaderInternal dnpMessageHeaderInternal,
            MPFHeaderInternal mpfHeaderInternal,
            ModuleContext moduleContext,
            String messageServiceAndType) {

        HeaderContextV2 contextV2 = new HeaderContextV2()
                .withAuthzToken(dnpMessageHeaderInternal.getAuthzToken())
                .withEventId(uuid())
                .withOwnerId(dnpMessageHeaderInternal.getOwnerId())
                .withAppName(moduleContext.getAppName())
                .withPublisher(uuid())
                .withTimestamp(utcNow());

        // TODO Check if DNPMessageHeaderInternal can be totally replaced by HeadersInternalRequestHeaderV2
        return new HeadersInternalRequestHeaderV2()
                .withEventName(messageServiceAndType)
                .withCorrelationId(StringUtils.EMPTY)
                .withLicensePlate(dnpMessageHeaderInternal.getLicensePlate())
                .withLocalizationCode(dnpMessageHeaderInternal.getLocalizationCode())
                .withDataspace(dnpMessageHeaderInternal.getDataSpace())
                .withFromMethod(StringUtils.EMPTY)
                .withStack(dnpMessageHeaderInternal.getStack())
                .withSpanId(dnpMessageHeaderInternal.getSpanId())
                .withTraceId(dnpMessageHeaderInternal.getTraceId())
                .withContextualOwner(dnpMessageHeaderInternal.getContextualOwner())
                .withProcessNetworkId(dnpMessageHeaderInternal.getProcessNetworkId())
                .withPartnerNetworkNodeId(dnpMessageHeaderInternal.getPartnerNetworkNodeId())
                .withBusinessObjectTypeId(dnpMessageHeaderInternal.getBusinessObjectTypeId())
                .withContext(contextV2)
                .withIsMock(false)
                .withAdditionalProperty(EventUtils.HEADER_MESSAGE_TYPE_KEY, mpfHeaderInternal.getInputMessageType());
    }

    /**
     * The method to create HeadersInternalRequestHeaderV2 based on DNP message header.
     *
     * @param dnpMessageHeaderInternal - dnp message header
     * @param inputMessageType         - input message type
     * @param moduleContext            - module context
     * @param messageService           - handler service
     * @return HeadersInternalRequestHeaderV2
     */
    public static HeadersInternalRequestHeaderV2 getHeadersFromMessage(
            DNPMessageHeaderInternal dnpMessageHeaderInternal,
            String inputMessageType,
            ModuleContext moduleContext,
            String messageService) {
        String messageServiceAndType = String.format("%s:%s", messageService, inputMessageType);

        HeaderContextV2 contextV2 = new HeaderContextV2()
                .withAuthzToken(dnpMessageHeaderInternal.getAuthzToken())
                .withEventId(uuid())
                .withOwnerId(dnpMessageHeaderInternal.getOwnerId())
                .withAppName(moduleContext.getAppName())
                .withPublisher(uuid())
                .withTimestamp(utcNow());

        LogLicensePlate logLicensePlate = new LogLicensePlate(dnpMessageHeaderInternal.getLicensePlate());

        // TODO Check if DNPMessageHeaderInternal can be totally replaced by HeadersInternalRequestHeaderV2
        return new HeadersInternalRequestHeaderV2()
                .withEventName(messageServiceAndType)
                .withCorrelationId(StringUtils.EMPTY)
                .withLicensePlate(logLicensePlate.generateChildLicensePlate())
                .withLocalizationCode(dnpMessageHeaderInternal.getLocalizationCode())
                .withDataspace(dnpMessageHeaderInternal.getDataSpace())
                .withFromMethod(StringUtils.EMPTY)
                .withStack(dnpMessageHeaderInternal.getStack())
                .withSpanId(dnpMessageHeaderInternal.getSpanId())
                .withTraceId(dnpMessageHeaderInternal.getTraceId())
                .withContextualOwner(dnpMessageHeaderInternal.getContextualOwner())
                .withProcessNetworkId(dnpMessageHeaderInternal.getProcessNetworkId())
                .withPartnerNetworkNodeId(dnpMessageHeaderInternal.getPartnerNetworkNodeId())
                .withBusinessObjectTypeId(dnpMessageHeaderInternal.getBusinessObjectTypeId())
                .withContext(contextV2)
                .withIsMock(false)
                .withAdditionalProperty(EventUtils.HEADER_MESSAGE_TYPE_KEY, inputMessageType);
    }

    /**
     * The method to create DNP message header based on HeadersInternalRequestHeaderV2
     *
     * @param headerV2 - HeadersInternalRequestHeaderV2
     * @return DNP Message header
     */
    public static DNPMessageHeaderInternal createDNPMessageHeader(HeadersInternalRequestHeaderV2 headerV2) {
        HeaderContextV2 contextV2 = headerV2.getContext();

        //TODO Networkobject id?
        DNPMessageHeaderInternal dnpMessageHeaderInternal = new DNPMessageHeaderInternal();
        dnpMessageHeaderInternal.setLicensePlate(headerV2.getLicensePlate());
        dnpMessageHeaderInternal.setLocalizationCode(headerV2.getLocalizationCode());
        dnpMessageHeaderInternal.setOwnerId(contextV2.getOwnerId());
        dnpMessageHeaderInternal.setNetworkNodeId(StringUtils.EMPTY);
        dnpMessageHeaderInternal.setPublishingAppName(contextV2.getAppName());
        dnpMessageHeaderInternal.setDataSpace(headerV2.getDataspace());
        dnpMessageHeaderInternal.setProcessNetworkId(headerV2.getProcessNetworkId());
        dnpMessageHeaderInternal.setPartnerNetworkNodeId(headerV2.getPartnerNetworkNodeId());
        dnpMessageHeaderInternal.setBusinessObjectTypeId(headerV2.getBusinessObjectTypeId());
        dnpMessageHeaderInternal.setContextualOwner(headerV2.getContextualOwner());
        dnpMessageHeaderInternal.setAuthzToken(contextV2.getAuthzToken());
        dnpMessageHeaderInternal.setSpanId(headerV2.getSpanId());
        dnpMessageHeaderInternal.setTraceId(headerV2.getTraceId());
        dnpMessageHeaderInternal.setStack(headerV2.getStack());
        dnpMessageHeaderInternal.setProcessNetworkId(headerV2.getProcessNetworkId());
        return dnpMessageHeaderInternal;
    }

    /**
     * The method to create DNP message header based on HeadersInternalRequestHeaderV2
     *
     * @param headerV2   HeadersInternalRequestHeaderV2
     * @param factHolder timerFactHolder with header values
     * @return DNP Message header
     */
    public static DNPMessageHeaderInternal createDNPTimerMessageHeader(HeadersInternalRequestHeaderV2 headerV2,
                                                                       TimerFactHolder factHolder) {
        DNPMessageHeaderInternal dnpMessageHeaderInternal = createDNPMessageHeader(headerV2);

        dnpMessageHeaderInternal.setAuthzToken(factHolder.getAuthzToken());
        dnpMessageHeaderInternal.setLicensePlate(factHolder.getLicensePlate());
        dnpMessageHeaderInternal.setLocalizationCode(factHolder.getLocalizationCode());
        dnpMessageHeaderInternal.setProcessNetworkId(factHolder.getProcessNetworkId());
        dnpMessageHeaderInternal.setContextualOwner(factHolder.getContextualOwner());
        dnpMessageHeaderInternal.setOwnerId(factHolder.getOwnerId());
        Map<String, Object> stackMap = Json.decodeValue(
                factHolder.getHeaderStack(), TypeReferences.MAP_STRING_OBJECT).orElse(new HashMap<>());
        dnpMessageHeaderInternal.setStack(stackMap);
        return dnpMessageHeaderInternal;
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
        HeadersInternalRequestHeaderV2 timerPublishedMessageHeader = cloneInternalRequestHeaders(headerV2);
        timerPublishedMessageHeader.getContext().setAuthzToken(factHolder.getAuthzToken());
        timerPublishedMessageHeader.setLicensePlate(factHolder.getLicensePlate());
        timerPublishedMessageHeader.setLocalizationCode(factHolder.getLocalizationCode());
        timerPublishedMessageHeader.setProcessNetworkId(factHolder.getProcessNetworkId());
        timerPublishedMessageHeader.setContextualOwner(factHolder.getContextualOwner());
        timerPublishedMessageHeader.getContext().setOwnerId(factHolder.getOwnerId());
        Map<String, Object> stackMap = Json.decodeValue(
                factHolder.getHeaderStack(), TypeReferences.MAP_STRING_OBJECT).orElse(new HashMap<>());
        timerPublishedMessageHeader.setStack(stackMap);

        return timerPublishedMessageHeader;
    }

    /**
     * Create a new instance of HeadersInternalRequestHeaderV2 that has the same content as the headers given.
     *
     * @param headerV2 Headers to clone.
     * @return A new instance of HeadersInternalRequestHeaderV2 that has the same content as the given headers.
     */
    private static HeadersInternalRequestHeaderV2 cloneInternalRequestHeaders(HeadersInternalRequestHeaderV2 headerV2) {
        return Json.encode(headerV2)
                .flatMap(jsonStr -> Json.decodeValue(jsonStr, HeadersInternalRequestHeaderV2.class))
                .orElseThrow(err -> new IllegalStateException("Failed to clone HeadersInternalRequestHeaderV2", err));
    }

    /**
     * Build a MPFHistoryImpl from MPFHistoryInternal.
     *
     * @param mpfHistoryInternal Object to build Impl from.
     * @return MPFHistory
     */
    public static MPFHistory buildMpfHistoryFromInternal(MPFHistoryInternal mpfHistoryInternal) {
        return MPFHistoryImpl.builder()
                .withHistory(mpfHistoryInternal.getHistory().stream()
                        .map(MessageUtils::buildHistoryEntryFromInternal)
                        .collect(Collectors.toList()))
                .build();
    }

    /**
     * Build MPFHeaderImpl from MPFHeaderInternal.
     *
     * @param mpfHeaderInternal Object to build Impl from
     * @return MPFHeader
     */
    private static MPFHeader buildMpfHeaderFromInternal(MPFHeaderInternal mpfHeaderInternal) {
        return MPFHeaderImpl.builder()
                .withDestinationMessageService(mpfHeaderInternal.getDestinationMessageService())
                .withInputMessageType(mpfHeaderInternal.getInputMessageType())
                .withInputMessageType(mpfHeaderInternal.getInputMessageType())
                .withMpfMessageClass(mpfHeaderInternal.getMessageClass())
                .build();
    }

    /**
     * Build MPFHistoryEntryImpl from MPFHistoryInternal.
     *
     * @param mpfHistoryEntryInternal Object to build Impl from
     * @return MPFHistoryEntry
     */
    private static MPFHistoryEntry buildHistoryEntryFromInternal(MPFHistoryEntryInternal mpfHistoryEntryInternal) {
        return MPFHistoryEntryImpl.builder()
                .withConsumedTime(mpfHistoryEntryInternal.getConsumedTime())
                .withPublishTime(mpfHistoryEntryInternal.getPublishTime())
                .withProcessTime(mpfHistoryEntryInternal.getProcessTime())
                .withSequenceNumber(mpfHistoryEntryInternal.getSequenceNumber())
                .withMpfHeader(buildMpfHeaderFromInternal(mpfHistoryEntryInternal.getMpfHeader()))
                .build();
    }

    /**
     * Build MPFStackImpl from MPFStackInternal.
     *
     * @param mpfStackInternal Object to build Impl from
     * @return MPFStack
     */
    public static MPFStack buildMpfStack(MPFStackInternal mpfStackInternal) {
        return MPFStackImpl.builder()
                .withStack(mpfStackInternal.getStack().stream()
                        .map(MessageUtils::buildMpfStackEntryFromInternal)
                        .collect(Collectors.toList()))
                .build();
    }

    /**
     * Build MPFStackEntryImpl from MPFStackEntryInternal
     *
     * @param mpfStackEntryInternal Object to build Impl from
     * @return MPFStackEntry
     */
    private static MPFStackEntry buildMpfStackEntryFromInternal(MPFStackEntryInternal mpfStackEntryInternal) {
        return MPFStackEntryImpl.builder()
                .withSequenceNumber(mpfStackEntryInternal.getSequenceNumber())
                .withInputMessageType(mpfStackEntryInternal.getInputMessgeType())
                .withMessageClass(mpfStackEntryInternal.getMessageClass())
                .withReturnMessageService(mpfStackEntryInternal.getReturnMessageService())
                .build();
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
     * Update the history section for MessageInternal.
     *
     * @param messageInternal - MessageInternal
     * @return - the same MessageInternal instance with a updated history section
     */
    public static MessageInternal updateMPFContextForHistory(MessageInternal messageInternal) {
        MPFContextInternal mpfContextInternal = messageInternal.getMpfContextInternal();
        MPFHistoryInternal historyInternal = mpfContextInternal.getMpfHistoryInternal();
        //Update history
        MPFHeaderInternal mpfHeaderInternal = messageInternal.getMpfHeaderInternal();
        var historySize = historyInternal.getHistory().size();
        int historySequenceNumber = historySize + 1;
        MPFHistoryEntryInternal historyEntryInternal = new MPFHistoryEntryInternal();
        historyEntryInternal.setSequenceNumber(historySequenceNumber);
        historyEntryInternal.setMpfHeader(mpfHeaderInternal.clone());
        if (historySize > 0 && mpfHeaderInternal.getMessageClass() != MPFMessageClass.DECIDER_RESPONSE) {
            var previousEntry = historyInternal.getHistory().get(historySize - 1);
            previousEntry.setProcessTime(mpfHeaderInternal.getPublishTime() - previousEntry.getConsumedTime());
        }
        historyEntryInternal.setConsumedTime(mpfHeaderInternal.getConsumedTime());
        historyEntryInternal.setPublishTime(mpfHeaderInternal.getPublishTime());
        historyInternal.getHistory().add(historyEntryInternal);
        return messageInternal;
    }

    /**
     * Bump up the message version if it has been processed successfully by message handlers
     *
     * @param mpfContextInternal - MPFContextInternal
     */
    public static void bumpUpMessageVersion(MPFContextInternal mpfContextInternal) {
        mpfContextInternal.setVersion(mpfContextInternal.getVersion() + 1);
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
     * Create MPFKafkaMessageInternal format with the corresponding MessageInternal
     *
     * @param messageInternal - S3 message object MessageInternal
     * @param contextLogger   - the context logger
     * @param moduleContext   - the module context
     * @return - MPF kafka message format
     */
    @Deprecated //TODO TLNK-39498 This is only used by MessageClientBase. Once that class is updated
    // this should be removed. It has been replaced by MessageAdapterV1.createMpfKafkaMessage
    public static MPFKafkaMessageInternal createMpfKafkaMessageFromMessageInternal(MessageInternal messageInternal,
                                                                                   ContextLogger contextLogger,
                                                                                   ModuleContext moduleContext) {
        String s3ObjectId = generateS3ObjectId(messageInternal.getMpfContextInternal().getMessageProcessingId(),
                messageInternal.getMpfContextInternal().getVersion());
        MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
        kafkaMessageInternal.setS3ObjectId(s3ObjectId);
        kafkaMessageInternal.setMpfHeaderInternal(messageInternal.getMpfHeaderInternal());
        kafkaMessageInternal.setDnpMessageHeaderInternal(messageInternal.getDnpMessageHeaderInternal());

        int kafkaStoragePayloadSize = MapUtils.getInteger(moduleContext.getConfigMap(), "kafkaStoragePayloadSize",
                MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT);
        int payloadSize = messageInternal.getPayload().length();
        contextLogger.debug(() -> "Payload size: " + payloadSize);
        if (payloadSize < kafkaStoragePayloadSize) {
            kafkaMessageInternal.setPayload(messageInternal.getPayload());
            kafkaMessageInternal.setMpfContextInternal(messageInternal.getMpfContextInternal());
            contextLogger.debug("Message size <= {}. Storing message payload in kafka and S3. "
                    + "Object Id [{}]", kafkaStoragePayloadSize, kafkaMessageInternal.getS3ObjectId());
        } else {
            contextLogger.debug("Message size > {}. Storing message payload only in S3. "
                    + "Object Id [{}]", kafkaStoragePayloadSize, kafkaMessageInternal.getS3ObjectId());
        }
        return kafkaMessageInternal;
    }

    /**
     * Generates the s3 object id.
     *
     * @param messageProcessingId message processing ID
     * @param version             object version
     * @return s3 object id
     */
    public static String generateS3ObjectId(String messageProcessingId, int version) {
        return String.format("%s-%s", messageProcessingId, version);
    }

    /**
     * Decodes incoming messages to be processed.
     *
     * @param mpfIntermediateMessage message to process
     * @param moduleContext          module context to use
     * @return single of the decoded TLObject
     */
    public static Single<TLObject> decodePayload(MPFIntermediateMessageV1 mpfIntermediateMessage,
                                                 ModuleContext moduleContext) {

        MessageInternal messageInternal = mpfIntermediateMessage.getMessageInternal();
        String payloadSchemaName = messageInternal.getMpfHeaderInternal().getPayloadSchemaName();
        String payload = messageInternal.getPayload();
        return Single.just(payloadSchemaName)
                .map(PojoSchemaUtils::getFullClassName)
                .map(moduleContext.getModuleClassLoader()::loadClass)
                .flatMap(payloadClazz -> Json.decodeValue(payload, payloadClazz).toSingle()
                        .map(TLObject.class::cast)
                        .onErrorResumeNext(err -> Single.error(new MPFBadRequestException("Payload schema ["
                                + payloadSchemaName + "] doesn't match configured schema", err))))
                .onErrorResumeNext(ex -> {
                    if (ex instanceof ClassNotFoundException) {
                        mpfIntermediateMessage.getContextLogger().info(
                                "Unable to find class for [{}], creating TLJsonObject instead",
                                payloadSchemaName);
                        return TLJsonObject.tlFromJson(payload)
                                .mapException(err ->
                                        new MPFInternalServerErrorException("Failed to load payload class", err))
                                .toSingle();
                    } else {
                        return Single.error(ex);
                    }
                });
    }

    /**
     * Validate the payload against the schema.
     *
     * @param message       message to process
     * @param moduleContext module context
     * @param vertx         vertx instance
     * @param appName       application name
     * @param topicName     topic name
     * @param payload       payload
     * @return the message
     */
    public static Single<MPFIntermediateMessageV1> validateJson(MPFIntermediateMessageV1 message,
                                                                ModuleContext moduleContext,
                                                                Vertx vertx,
                                                                String appName,
                                                                String topicName,
                                                                String payload) {

        if (message.getPayload() instanceof TLJsonObject) {
            // Skip validation
            return Single.just(message);
        } else {
            return JsonSchemaManager.getInstance(moduleContext)
                    .validateJson(vertx, appName, payload, topicName, message.getContextLogger())
                    .toSingleDefault(message);
        }
    }

    /**
     * Censors the AuthZ token in a JSON string before we log it.
     *
     * @param s3Message Message from S3 to censor
     * @return S3 message with AuthZ Token censored
     */
    public static String censorAuthZToken(String s3Message) {
        return s3Message.replaceAll(AUTHZ_TOKEN_REGEX, AUTHZ_TOKEN_CENSOR);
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
     * @return The new Message
     */
    public static Message createNewMessage(List<MessageStackEntry> stack, HeadersInternalRequestHeaderV2 header) {
        return new Message()
                .withSchemaVersion("2")
                .withStack(stack)
                //.withMessageFlow(null) //TODO Replace this once MessageFlow is implemented
                .withContext(new MessageContext()
                        .withHeaders(header)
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
     * @param partitionGroupConfiguration - configuration for partition group to use for message.
     * @param translateClient             - translateClient
     * @param stack                       - message stack to persist
     * @param messageFlow                 - messageFlow information
     * @return Message object for sending an MPF request
     */
    public static Message createMessage(ContextLogger logger, String messageType, String messageService,
                                        TLObject payload, HeadersInternalRequestHeaderV2 header,
                                        ActionFetchMessageTypeMessageTypeTypeDef redisMessageType,
                                        String messageProcessingId,
                                        String destinationTLRegion, String originatingTLRegion,
                                        PartitionGroupConfiguration partitionGroupConfiguration,
                                        Optional<TranslateClient> translateClient, List<MessageStackEntry> stack,
                                        TLMessageFlowState messageFlow) {
        long timeNow = MessageUtils.getTimeNow();
        if (null == stack) {
            stack = new ArrayList<>();
        }
        Message message = MessageUtils.createNewMessage(stack, header)
                .withS3MessageFile(messageProcessingId)
                .withPartitionGroupConfiguration(partitionGroupConfiguration)
                //All BaseMessageDetail setters below this line
                .withMessageProcessingId(messageProcessingId)
                .withMessageType(messageType)
                .withMessageService(messageService)
                .withStepName(null)
                .withMessagePublishedTime(timeNow)
                .withMessageProcessingStartedTime(timeNow)
                .withPaused(false)
                .withMessageFlow(messageFlow)
                .withDestinationTLRegion(destinationTLRegion)
                .withOriginatingTLRegion(originatingTLRegion)
                .withContextVariables(new HashMap<>())
                .withMessageClass(redisMessageType.getMessageClass())
                .withPayloadSchemaName(redisMessageType.getPayloadSchemaName())
                .withPayload(MessageUtils.getPayload(logger, payload, "sendRequest", translateClient));
        return MessageKeyUtils.populateS3MessageKeyForSelf(message);
    }

    /**
     * The method to create a v2 Message from an executed Request timer.
     *
     * @param logger              - contextLogger to log errors
     * @param messageType         - message type
     * @param messageService      - message service
     * @param payload             - payload
     * @param header              - Header for the message being sent
     * @param redisMessageType    - Message type from Redis
     * @param messageProcessingId - Message ID based off the GUID and type/service
     * @param translateClient     - translateClient
     * @param stack               - message stack to persist
     * @param timerHolder         - holder for timer values
     * @param messageFlowState    - message flow state
     * @return Message object for sending an MPF request
     */
    public static Single<Message> createTimerRequestMessage(ContextLogger logger, String messageType,
                                                            String messageService, TLObject payload,
                                                            HeadersInternalRequestHeaderV2 header,
                                                            ActionFetchMessageTypeMessageTypeTypeDef redisMessageType,
                                                            String messageProcessingId,
                                                            Optional<TranslateClient> translateClient,
                                                            List<MessageStackEntry> stack,
                                                            TimerRequestHolder timerHolder,
                                                            TLMessageFlowState messageFlowState) {
        long timeNow = MessageUtils.getTimeNow();
        List<MessageStackEntry> finalStack;
        finalStack = Objects.requireNonNullElseGet(stack, ArrayList::new);
        return MultiRegionMessageUtils.getCurrentTLRegion(logger)
                .map(currentRegion -> MessageKeyUtils.populateS3MessageKeyForSelf(new Message()
                        .withS3MessageFile(messageProcessingId)
                        .withSchemaVersion("2")
                        .withStack(finalStack)
                        .withMessageFlow(messageFlowState)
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
                        .withMessageType(messageType)
                        .withMessageService(messageService)
                        .withStepName(null)
                        .withMessagePublishedTime(timeNow)
                        .withMessageProcessingStartedTime(timeNow)
                        .withPaused(false)
                        .withOriginatingTLRegion(currentRegion.orElse(null))
                        .withDestinationTLRegion(timerHolder.getDestinationRegion() == null
                                ? currentRegion.orElse(null)
                                : timerHolder.getDestinationRegion())
                        .withContextVariables(new HashMap<>())
                        .withMessageClass(redisMessageType.getMessageClass())
                        .withPayloadSchemaName(redisMessageType.getPayloadSchemaName())
                        .withPayload(MessageUtils.getPayload(logger, payload, "sendRequest", translateClient))
                        .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                .withPartitionGroupName(timerHolder.getPartitionGroup())))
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
     * @param messageFlow                  - Workflow states for message
     * @return Message object for sending an MPF response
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
                                                TLMessageFlowState messageFlow) {
        long timeNow = MessageUtils.getTimeNow();
        if (null == stack) {
            stack = new ArrayList<>();
        }
        Message newMessage = MessageUtils.createNewMessage(stack, header);
        return newMessage.withS3Details(newMessage.getS3Details().withRequestDetails(messageRequestDetail))
                .withS3MessageKey(s3MessageKey)
                .withS3MessageFile(messageProcessingId)
                .withPartitionGroupConfiguration(partitionGroupConfiguration)
                //All BaseMessageDetail setters below this line
                .withMessageProcessingId(messageProcessingId)
                .withMessageType(messageType)
                .withMessageService(messageService)
                .withStepName(null)
                .withMessagePublishedTime(timeNow)
                .withMessageProcessingStartedTime(messageProcessingStartedTime)
                .withPaused(false)
                .withMessageFlow(messageFlow)
                .withDestinationTLRegion(destinationTLRegion)
                .withOriginatingTLRegion(originatingTLRegion)
                .withContextVariables(new HashMap<>())
                .withMessageClass(redisMessageType.getMessageClass())
                .withPayloadSchemaName(redisMessageType.getPayloadSchemaName())
                .withPayload(MessageUtils.getPayload(logger, payload, "sendRequest", translateClient));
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
     * @return message stack entry from top of stack
     */
    public static MessageStackEntry getLatestMessageStackEntry(Message message) {
        List<MessageStackEntry> stack = message.getStack();
        return stack.get(stack.size() - 1);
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
            retrialConfiguration = new MessageRetrialConfiguration();
        }
        if (retrialConfiguration.getParkBackOffInSeconds() <= 0) {
            retrialConfiguration.setParkBackOffInSeconds(EnvironmentUtils.getDefaultParkMessageBackoffSeconds());
        }
        if (retrialConfiguration.getMaxRetryCount() <= 0) {
            retrialConfiguration.setMaxRetryCount(EnvironmentUtils.getDefaultParkMessageMaxRetryCount());
        }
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
                        } else if (DeciderMessageUtils.isDeciderMessageClass(messageClass)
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
     */
    public static void validateMessageOptions(MessageOptions messageOptions, List<String> availableTlRegions,
                                              ContextLogger logger) {
        if (null == messageOptions) {
            throw new IllegalArgumentException("messageOptions cannot be null");
        }
        Optional<String> destinationRegion = MultiRegionMessageUtils.getDestinationTLRegion(messageOptions);
        if (destinationRegion.isPresent() && !availableTlRegions.contains(destinationRegion.get())) {
            if (CollectionUtils.isEmpty(availableTlRegions)) {
                logger.warn("No available TL regions were found, bypassing destination region validation.");
            } else {
                throw new IllegalArgumentException(String.format(INVALID_DESTINATION_REGION, destinationRegion.get()));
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
                ? Json.IMPL.decodeValueRelaxed(message.getPayload(), MessageServiceManagerTimerMessagePayloadV3.class)
                .toSingle()
                .flatMap(timerPayload ->
                        Json.IMPL.decodeValueRelaxed(timerPayload.getData().getPayload(), GenericTLObject.class)
                                .toSingle()
                                .flatMap(payloadToUpdate -> MPFConfigRetriever.getInstance()
                                        .getConfigForMessageType(timerPayload.getData().getMessageType())
                                        .flatMap(messageType -> Single.just(Pair.of(payloadToUpdate,
                                                messageType.getPayloadSchemaName())))))
                .onErrorResumeNext(err -> Single.error(new MPFBadRequestException("Failed to get "
                        + "payload and schema of timer payload to update for presigned urls.", err)))
                : getNestedPayloadToUpdateForMessage(message.getPayload(), message.getPayloadSchemaName());
    }

    /**
     * Update any non-blank presigned url fields for the payload of an outgoing message.
     *
     * @param message     Outgoing message with payload to update.
     * @param context     TL Context
     * @param mpfS3Helper Helper for MPF S3 ops
     * @param mpfS3Client MPF S3 client
     * @return Single of updated message.
     */
    public static Single<Message> updateMessagePayloadForOutgoingMessage(Message message,
                                                                         TLContext context,
                                                                         MPFS3Helper mpfS3Helper,
                                                                         MPFS3Client mpfS3Client) {
        return getPayloadToUpdateForOutgoingMessage(message)
                .flatMap(payloadToUpdateAndSchemaName -> MPFPayloadScanner.getInstance()
                        .getPreSignedUrlFields(new EventClientHolder(context), payloadToUpdateAndSchemaName.getRight())
                        .flatMap(urlFields -> {
                            context.log().debug(() -> "Found presignedUrl fields " + urlFields + " for "
                                    + "payloadSchemaName " + payloadToUpdateAndSchemaName.getRight());
                            Map<String, Object> payloadMap = Json.IMPL.getMapper()
                                    .convertValue(payloadToUpdateAndSchemaName.getLeft(), new TypeReference<>() {});
                            return mpfS3Helper.copyPresignedUrlsToMPFS3Location(urlFields,
                                            payloadMap, payloadToUpdateAndSchemaName.getRight(), message,
                                            mpfS3Client, context.log())
                                    .andThen(Single.defer(() ->
                                            Single.just(Json.IMPL.getMapper().writeValueAsString(payloadMap))));
                        })).flatMap(updatedPayload -> getUpdatedPayloadForOutgoingMessage(message, updatedPayload)
                        .map(message::withPayload));
    }

    /**
     * Get the full message payload with the payload updated for the presigned urls for an outgoing message.
     *
     * @param message             Outgoing message to get updated payload for.
     * @param updatedInnerPayload Updated payload. May be a nested field in the message payload, such as for timers.
     * @return Single of updated message payload.
     */
    public static Single<String> getUpdatedPayloadForOutgoingMessage(Message message, String updatedInnerPayload) {
        return message.getPayloadSchemaName().startsWith(TIMER_MESSAGE_PAYLOAD_SCHEMA)
                ? Json.IMPL.decodeValueRelaxed(message.getPayload(), MessageServiceManagerTimerMessagePayloadV3.class)
                .flatMap(timerPayload -> {
                    timerPayload.getData().setPayload(updatedInnerPayload);
                    return Json.encode(timerPayload);
                }).mapException(err ->
                        new MPFBadRequestException("Failed to update payload of timer for pre-signed urls.", err))
                .toSingle()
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
                ? Json.IMPL.decodeValueRelaxed(payload, EnvironmentManagerMpfErrorPayloadV1.class)
                        .toSingle().flatMap(errorPayload -> MPFConfigRetriever.getInstance()
                                .getConfigForMessageType(getInitiatingMessageTypeFqn(
                                        errorPayload.getData().getInitiatingMessageType()))
                                .flatMap(messageType -> getNestedPayloadToUpdateForMessage(
                                        errorPayload.getData().getInitiatingPayload(),
                                        messageType.getPayloadSchemaName())))
                .onErrorResumeNext(err -> Single.error(new MPFBadRequestException("Failed to get "
                        + "payload and schema of error payload to update for presigned urls.", err)))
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
     * @param mpfs3Client       s3 client to use
     * @param logger            logger to use
     * @return Single pair of the payload to update as a generic object and its payloadSchemaName
     */
    public static Single<Pair<GenericTLObject, String>> getPayloadToUpdateForForwardingMessage(
            String payload, String payloadSchemaName, MPFS3Client mpfs3Client, ContextLogger logger) {
        return payloadSchemaName.startsWith(FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX)
                ? Json.IMPL.decodeValueRelaxed(payload, ForwardingOutboundMpfMessageV1.class).toSingle()
                        .flatMap(forwardingPayload ->  {
                            if (null != forwardingPayload.getData().getAppS3Message()) {
                                return Single.just(forwardingPayload.getData().getAppS3Message());
                            } else {
                                // Use presignedUrl to retrieve message file
                                return MPFS3Helper.getMPFMessageFromS3Transfer(
                                        forwardingPayload.getData().getPresignedS3MessageFile(),
                                        mpfs3Client, logger);
                            }
                        })
                        .flatMap(messageString -> Json.IMPL.decodeValueRelaxed(messageString, Message.class)
                                .toSingle().flatMap(message ->
                                        getPayloadToUpdateForForwardingMessage(message.getPayload(),
                                                message.getPayloadSchemaName(), mpfs3Client, logger)))
                // Nested payloads may be errors that need updating.
                : getNestedPayloadToUpdateForMessage(payload, payloadSchemaName);
    }

    /**
     * Get the full message payload with the payload updated for the presigned urls for an incoming message.
     *
     * @param payload             Payload to update for presignedUrls.
     * @param payloadSchemaName   Paylaod schema name for payload.
     * @param updatedInnerPayload Updated payload. May be a nested field in the payload, such as for error messages.
     * @return Updated message payload.
     */
    public static Single<String> updateNestedPayloadForMessage(String payload,
                                                               String payloadSchemaName,
                                                               String updatedInnerPayload) {
        return payloadSchemaName.startsWith(ERROR_MESSAGE_PAYLOAD_SCHEMA)
                ? Json.IMPL.decodeValueRelaxed(payload, EnvironmentManagerMpfErrorPayloadV1.class)
                        .toSingle().flatMap(errorPayload -> MPFConfigRetriever.getInstance()
                                .getConfigForMessageType(getInitiatingMessageTypeFqn(
                                        errorPayload.getData().getInitiatingMessageType()))
                                .flatMap(messageType -> updateNestedPayloadForMessage(
                                        errorPayload.getData().getInitiatingPayload(),
                                        messageType.getPayloadSchemaName(), updatedInnerPayload))
                                .flatMap(updatedInitiatingPayload -> {
                                    errorPayload.getData().setInitiatingPayload(updatedInitiatingPayload);
                                    return Single.just(Json.encode(errorPayload).get());
                                })).onErrorResumeNext(err -> Single.error(new MPFBadRequestException(
                                "Failed to update payload of error payload for presigned urls.", err)))
                : Single.just(updatedInnerPayload);
    }

    /**
     * Get the full message payload with the payload updated for the presigned urls for an incoming message.
     *
     * @param payload             Payload to update for presignedUrls.
     * @param payloadSchemaName   Paylaod schema name for payload.
     * @param updatedInnerPayload Updated payload. May be a nested field in the payload, such as for error messages.
     * @param mpfs3Client         s3 client to use
     * @param contextLogger       logger to use
     * @return Updated message payload.
     */
    public static Single<String> getUpdatedPayloadForForwardingMessage(String payload,
                                                                       String payloadSchemaName,
                                                                       String updatedInnerPayload,
                                                                       MPFS3Client mpfs3Client,
                                                                       ContextLogger contextLogger) {
        return payloadSchemaName.startsWith(FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX)
                ? Json.IMPL.decodeValueRelaxed(payload, ForwardingOutboundMpfMessageV1.class).toSingle()
                        .flatMap(forwardingPayload -> forwardingPayload.getData().getAppS3Message()
                                != null ? Single.just(forwardingPayload.getData().getAppS3Message())
                                .flatMap(messageStr -> getUpdatedForwardingPayload(forwardingPayload,
                                        messageStr, updatedInnerPayload, mpfs3Client,
                                        contextLogger, true))
                                : MPFS3Helper.getMPFMessageFromS3Transfer(forwardingPayload.getData()
                                .getPresignedS3MessageFile(), mpfs3Client, contextLogger)
                                .flatMap(messageStr -> getUpdatedForwardingPayload(forwardingPayload,
                                        messageStr, updatedInnerPayload, mpfs3Client,
                                        contextLogger, false)))
                : updateNestedPayloadForMessage(payload, payloadSchemaName, updatedInnerPayload);
    }

    /**
     * Updates Payload on Forwarding message with presignedUrls then re-encodes forwarding message.
     *
     * @param forwardingPayload     forwarding payload to update
     * @param messageString         message contained on the forwarding payload
     * @param updatedInnerPayload   updated payload of message from forwarding payload
     * @param mpfs3Client           s3 client to use
     * @param contextLogger         logger to use
     * @param isAppS3Message        true if message is encoded on Forwarding messaage.
     * @return  Single of updated encoded fowarding message.
     */
    private static Single<String> getUpdatedForwardingPayload(ForwardingOutboundMpfMessageV1 forwardingPayload,
                                                              String messageString, String updatedInnerPayload,
                                                              MPFS3Client mpfs3Client, ContextLogger contextLogger,
                                                              boolean isAppS3Message) {
        return Json.IMPL.decodeValueRelaxed(messageString, Message.class).toSingle()
                .flatMap(message -> getUpdatedPayloadForForwardingMessage(message.getPayload(),
                        message.getPayloadSchemaName(), updatedInnerPayload, mpfs3Client, contextLogger)
                                .flatMap(updatedPayload -> isAppS3Message
                                        ? Json.encode(message.withPayload(updatedPayload))
                                        .flatMap(updatedMsg -> Json.encode(forwardingPayload
                                        .withData(forwardingPayload.getData()
                                                .withAppS3Message(updatedMsg)))).toSingle()
                                        : Json.encode(message.withPayload(updatedPayload)).toSingle()
                                        .flatMap(messageStr -> mpfs3Client.putObjectAsBytes(MessageKeyUtils
                                                        .createS3TransferMessageKeyForSelf(message),
                                                messageStr.getBytes(),
                                                S3TypeEnum.TRANSFER))
                                        .flatMap(ign -> Json.encode(forwardingPayload).toSingle())));
    }

    /**
     * Get the message type fqn for a given error payload's initiatingMessageType.
     *
     * @param initiatingMessageType Initiating message type to get FQN for.
     * @return Given message type or message type appended with version suffix for error response message type.
     */
    private static String getInitiatingMessageTypeFqn(String initiatingMessageType) {
        return initiatingMessageType.contains(MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE)
                ? MPFErrorHandlingUtil.getMPFDeciderErrorMessageTypeFQN()
                : initiatingMessageType;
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
}
