/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.github.jknack.handlebars.internal.text.StringEscapeUtils;
import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.messages.MPFHeader;
import com.tracelink.dnp.api.context.messages.MPFHistory;
import com.tracelink.dnp.api.context.messages.MPFHistoryEntry;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.messages.MPFStack;
import com.tracelink.dnp.api.context.messages.MPFStackEntry;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.MessageService;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev1.MessageType;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFContextImpl;
import com.tracelink.dnp.sdk.mpf.message.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFHeaderImpl;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessage;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryEntryImpl;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryImpl;
import com.tracelink.dnp.sdk.mpf.message.history.MPFHistoryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackEntryImpl;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackEntryInternal;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackImpl;
import com.tracelink.dnp.sdk.mpf.message.stack.MPFStackInternal;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.PojoSchemaUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.reactivex.Single;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.StringUtils;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;

/**
 * Util class for message
 */
public class MessageUtils {

    protected static long MAX_PAYLOAD_SIZE_KAFKA_STORAGE = 1048576;

    public static final String DECIDER_MESSAGE_SERVICE_TYPE = "decider";
    public static final String ACTIVITY_MESSAGE_SERVICE_TYPE = "activity";
    public static final String NOTIFICATION_MESSAGE_SERVICE_TYPE = "notification";

    private static final String AUTHZ_TOKEN_REGEX = "\"authzToken\":\"[^\"]*\"";
    private static final String AUTHZ_TOKEN_CENSOR = "\"authzToken\":\"[CENSORED]\"";
    private static final Pattern PATTERN = Pattern
            .compile("(i18n\\.(solution|app)\\.)([a-zA-Z0-9-_]+\\.)*?(i18n)", Pattern.MULTILINE);

    public static Single<String> getPayloadSchemaNameForMessageType(String messageType) {
        return MPFConfigRetrieverRegistry.getInstance().getTlMpfConfigRetriever().getConfigForMessageType(messageType)
                .map(MessageType::getPayloadSchemaName);
    }

    /**
     * The method to create Kafka Producer record based on MPFKafkaMessageInternal
     *
     * @param kafkaMessageInternal   - MessageInternal
     * @return  Single of KafkaProducerRecord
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
            return MPFConfigRetrieverRegistry.getInstance().getTlMpfConfigRetriever()
                    .getConfigForMessageType(mpfHeaderInternal.getInputMessageType())
                    .map(MessageType::getDefaultTopicFqn)
                    .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic);
        } else {
            return MPFConfigRetrieverRegistry.getInstance().getTlMpfConfigRetriever()
                    .getConfigForMessageService(mpfHeaderInternal.getDestinationMessageService())
                    .map(MessageService::getDefaultTopicFqn)
                    .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic);
        }
    }


    /**
     * The method to create Kafka Producer record based on MPFKafkaMessageInternal
     *
     * @param kafkaMessageInternal   - MessageInternal
     * @return  Single of KafkaProducerRecord
     */
    public static Single<String> getKafkaTopicName(MPFKafkaMessageInternal
                                                           kafkaMessageInternal) {
        MPFHeaderInternal mpfHeaderInternal = kafkaMessageInternal.getMpfHeaderInternal();
        boolean isFact = mpfHeaderInternal.getMessageClass().equals(MPFMessageClass.FACT);
        return getKafkaTopicForMessage(isFact,
                (isFact ? mpfHeaderInternal.getInputMessageType() : mpfHeaderInternal.getDestinationMessageService()));
    }

    private static Single<String> getKafkaTopicForMessage(boolean isFact, String topicOwningValue) {
        if (isFact) {
            return MPFConfigRetrieverRegistry.getInstance().getTlMpfConfigRetriever()
                    .getConfigForMessageType(topicOwningValue)
                    .map(MessageType::getDefaultTopicFqn)
                    .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic);
        } else {
            return MPFConfigRetrieverRegistry.getInstance().getTlMpfConfigRetriever()
                    .getConfigForMessageService(topicOwningValue)
                    .map(MessageService::getDefaultTopicFqn)
                    .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic);
        }
    }

    /**
     *
     * The method translates Json encoded payload of messageInternal objects using translateClient
     * passed as the parameter. It performs translation only if the
     * pattern '(i18n\.(solution|app)\.)([a-zA-Z0-9-_]+\.)*(i18n)' matches are found in the payload string.
     * Example:
     * input -
     *  payload - "{ \"message\": \"i18n.solution.incident.welcomeMessage.i18n This is Opus"}"
     *  resourceValues for language en (retrieved from 'RESOURCE_TABLE:{solutionId}' hash) -
     *      "incident.welcomeMessage": "Hi Tracelinkers."
     * output -
     *  "{ \"message\": \"Hi Tracelinkers. This is Opus"}"
     * Sample keys:
     * 'i18n.solution.incident.currency.i18n'
     * 'i18n.solution.metadatamanager.gql.displayName.i18n'
     * 'i18n.app.experience-manager.message.error.NO_UISCREENS_MATCHING_ROUTE.i18n'
     * 'i18n.app.experience-manager.message.error.ERROR_GETTING_UISCREENS_BY_ROUTE.i18n'
     *
     *
     * @param payload            the response payload.
     * @param translateClient    solutionId associated with the request.
     *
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
     *
     * This method is used to translate payload of decider and notification messageInternal objects
     * It calls the translate method only if the translateClient is present. It accepts a payload object,
     * context logger and method name to log the caller if there is an encoding error.
     *
     * @param logger             context logger to log errors
     * @param payloadObject      the response payloadObject.
     * @param method             caller method
     * @param translateClient    solutionId associated with the request.
     *
     * @return the translated payload or the same payload if there is an error.
     */
    public static String getPayload(ContextLogger logger, TLObject payloadObject,
                                     String method,
                                     Optional<TranslateClient> translateClient) {
        String payload = Json.encode(payloadObject)
                .onFailure(error -> logger.error("Error occurred during " + method
                        + " encoding of translated payload:", error))
                .orElseThrow(IllegalArgumentException::new);
        return translateClient.isPresent() ? translatePayloadAct(payload,translateClient.get()) : payload;
    }

    /**
     * create Kafka producer record for error message internal
     * @param errKafkaMessageInternal   - error message internal
     * @param deadletterQueueTopicFQN   - deadletter queue topic name
     * @return  Kafka producer record
     */
    public static Single<KafkaProducerRecord> getKafkaProducerRecordForError(MPFKafkaMessageInternal
                                                                                     errKafkaMessageInternal,
                                                                             String deadletterQueueTopicFQN) {
        return Single.just(deadletterQueueTopicFQN)
                .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic)
                .map(topic -> KafkaProducerRecord
                        .create(topic, Json.encode(errKafkaMessageInternal)
                                .orElseThrow(IllegalStateException::new)));
    }

    /**
     * The method to create HeadersInternalRequestHeaderV2 based on DNP message header.
     *
     * @param messageInternal - Internal message
     * @param moduleContext   - Module context
     * @param messageServiceAndType - handler service and type
     * @return HeadersInternalRequestHeaderV2
     */
    public static HeadersInternalRequestHeaderV2 getHeadersFromMessage(MessageInternal messageInternal,
                                                                       ModuleContext moduleContext,
                                                                       String messageServiceAndType) {
        return getHeadersFromMessage(
                messageInternal.getDnpMessageHeaderInternal(),
                messageInternal.getMpfHeaderInternal(),
                moduleContext, messageServiceAndType);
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
     * @param messageServiceAndType - handler service and type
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
                .withAdditionalProperty(EventUtils.HEADER_MESSAGE_TYPE_KEY, mpfHeaderInternal.getInputMessageType());
    }

    /**
     * The method to create DNP message header based on HeadersInternalRequestHeaderV2
     * @param headerV2  - HeadersInternalRequestHeaderV2
     * @return  DNP Message header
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
     * @param headerV2         HeadersInternalRequestHeaderV2
     * @param factHolder       timerFactHolder with header values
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
                factHolder.getStack(), TypeReferences.MAP_STRING_OBJECT).orElse(new HashMap<>());
        dnpMessageHeaderInternal.setStack(stackMap);
        return dnpMessageHeaderInternal;
    }

    /**
     * Build MPF context from the message internal.
     *
     * @param messageInternal Message to build context from
     * @return MPFContext
     */
    public static MPFContext buildMpfContext(MessageInternal messageInternal) {
        return MPFContextImpl.builder()
                .withInputMessageType(messageInternal.getMpfHeaderInternal().getInputMessageType())
                .withMessageProcessingId(messageInternal.getMpfContextInternal().getMessageProcessingId())
                .withPublishingAppName(messageInternal.getDnpMessageHeaderInternal().getPublishingAppName())
                .withMpfHistory(MessageUtils.buildMpfHistoryFromInternal(messageInternal.getMpfContextInternal()
                        .getMpfHistoryInternal()))
                .withMpfStack(buildMpfStack(messageInternal.getMpfContextInternal().getMpfStackInternal()))
                .build();
    }

    /**
     * Build a MPFHistoryImpl from MPFHistoryInternal.
     *
     * @param mpfHistoryInternal Object to build Impl from.
     * @return MPFHistory
     */
    private static MPFHistory buildMpfHistoryFromInternal(MPFHistoryInternal mpfHistoryInternal) {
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
    private static MPFStack buildMpfStack(MPFStackInternal mpfStackInternal) {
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
        return Utils.createLogger(headers.getDataspace(), headers.getEventName(),
                headers.getContext().getOwnerId(), handlerClassName, headers.getLicensePlate(), moduleContext);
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
        if (historySize > 0 && mpfHeaderInternal.getMessageClass() != MPFMessageClass.END_MESSAGE_PROCESSING) {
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
     * @param mpfContextInternal    - MPFContextInternal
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
     * @param messageInternal       - S3 message object MessageInternal
     * @param contextLogger         - the context logger
     * @return                      - MPF kafka message format
     */
    public static MPFKafkaMessageInternal createMpfKafkaMessageFromMessageInternal(MessageInternal messageInternal,
                                                                                   ContextLogger contextLogger) {
        String s3ObjectId = generateS3ObjectId(messageInternal.getMpfContextInternal().getMessageProcessingId(),
                messageInternal.getMpfContextInternal().getVersion());
        MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
        kafkaMessageInternal.setS3ObjectId(s3ObjectId);
        kafkaMessageInternal.setMpfHeaderInternal(messageInternal.getMpfHeaderInternal());
        kafkaMessageInternal.setDnpMessageHeaderInternal(messageInternal.getDnpMessageHeaderInternal());
        if (messageInternal.getPayload().length() < MAX_PAYLOAD_SIZE_KAFKA_STORAGE) {
            kafkaMessageInternal.setPayload(messageInternal.getPayload());
            kafkaMessageInternal.setMpfContextInternal(messageInternal.getMpfContextInternal());
            contextLogger.debug("Message size <= 1mb. Storing message payload in kafka and S3. "
                    + "Object Id [{}]", kafkaMessageInternal.getS3ObjectId());
        } else {
            contextLogger.debug("Message size > 1mb. Storing message payload only in S3. "
                    + "Object Id [{}]", kafkaMessageInternal.getS3ObjectId());
        }
        return kafkaMessageInternal;
    }

    /**
     * Updates the kafkaMessageInternal if the message payload is smaller than 1MB
     *
     * @param messageInternal      the message internal object
     * @param kafkaMessageInternal the kafka message internal object
     * @param contextLogger        the context logger
     */
    public static void updateMpfKafkaMessageFromMessageInternal(MessageInternal messageInternal,
                                                                MPFKafkaMessageInternal kafkaMessageInternal,
                                                                ContextLogger contextLogger) {
        if (messageInternal.getPayload().length() < MAX_PAYLOAD_SIZE_KAFKA_STORAGE) {
            kafkaMessageInternal.setPayload(messageInternal.getPayload());
            kafkaMessageInternal.setMpfContextInternal(messageInternal.getMpfContextInternal());
            contextLogger.debug("Message size <= 1mb. Storing message payload in kafka and S3. "
                    + "Object Id [{}]", kafkaMessageInternal.getS3ObjectId());
        } else {
            contextLogger.debug("Message size > 1mb. Storing message payload only in S3. "
                    + "Object Id [{}]", kafkaMessageInternal.getS3ObjectId());
        }
    }

    /**
     * Generates a unique relative key for s3 using a combination of message processing id and the version
     * @param mpfContextInternal    - mpfContextInternal
     * @return  the generated s3 object id.
     */
    public static String generateS3ObjectId(String messageProcessingId, int version) {
        return String.format("%s-%s", messageProcessingId, version);
    }

    /**
     * Decodes incoming messages to be processed.
     *
     * @param mpfIntermediateMessage message to process
     * @param moduleContext         module context to use
     * @return                      single of the decoded tlobject
     */
    public static Single<TLObject> decodePayload(MPFIntermediateMessage mpfIntermediateMessage,
                                                 ModuleContext moduleContext) {

        return Single.fromCallable(() -> mpfIntermediateMessage.getMessageInternal()
                .getMpfHeaderInternal().getPayloadSchemaName())
                .map(PojoSchemaUtils::getFullClassName)
                .map(moduleContext.getModuleClassLoader()::loadClass)
                .onErrorResumeNext(err ->
                        Single.error(new MPFInternalServerErrorException("Failed to load payload class", err)))
                .flatMap(payloadClazz -> Json.decodeValue(mpfIntermediateMessage.getMessageInternal().getPayload(),
                        payloadClazz).toSingle())
                .map(TLObject.class::cast)
                .onErrorResumeNext(err ->
                        Single.error(new MPFBadRequestException("Payload schema doesn't match configured schema", err))
                );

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
     * @param moduleContext module context
     * @param className Name of the class
     * @return ContextLogger instance
     */
    public static ContextLogger createContextLogger(ModuleContext moduleContext, String className) {
        return Utils.createLogger(GlobalConstants.STARTUP_EVENTNAME, GlobalConstants.STARTUP_DATASPACE,
            GlobalConstants.LOGGER_OWNER_ID, className, moduleContext);
    }
}
