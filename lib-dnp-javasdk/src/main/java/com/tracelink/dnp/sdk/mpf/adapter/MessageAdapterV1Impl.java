/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.adapter;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v1.js.DnpMessageProcessorJsV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpMessageProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpMessageProcessorRxV1;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFContextImpl;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.micrometer.core.instrument.DistributionSummary;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.jetbrains.annotations.NotNull;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createLoggerForHandler;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getTimeNow;
import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;

/**
 * Message adapter for version 1 of MPF.
 * Created by alyman on 27Oct2021
 */
public class MessageAdapterV1Impl implements MessageAdapter {

    private ModuleContext moduleContext;
    private MPFKafkaMessageInternal inputKafkaMessage;
    private MessageInternal inputMessageInternal;

    private final DistributionSummary kafkaMetricThrottle;
    private final MPFS3Helper mpfs3Helper;
    private final MPFS3Client mpfs3Client;
    private ContextLogger messageLogger;
    private final Vertx vertx;
    private final MPFContextReqsCarrier contextReqs;

    /**
     * Constructor for V1 message adapter.
     *
     * @param vertx             vertx instance
     * @param inputKafkaMessage input kafka message
     * @param moduleContext     module context
     * @param contextLogger     context logger
     * @param contextReqs       required objects for context
     * @param mpfs3Client       the s3 client for mpf processing
     */
    private MessageAdapterV1Impl(Vertx vertx, MPFKafkaMessageInternal inputKafkaMessage, ModuleContext moduleContext,
                                 ContextLogger contextLogger, MPFContextReqsCarrier contextReqs,
                                 MPFS3Client mpfs3Client) {
        this.inputKafkaMessage = inputKafkaMessage;
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        kafkaMetricThrottle = metricRegistry.summary(MPFKafkaConsumer.class, "kafka.throttle.time");
        this.mpfs3Helper = new MPFS3Helper(contextLogger, moduleContext, vertx);
        this.mpfs3Client = mpfs3Client;
        this.moduleContext = moduleContext;
        this.vertx = vertx;
        this.contextReqs = contextReqs;
    }

    /**
     * Initialization of the message adapter. Retrieves the payload from the message if available,
     * and from s3 if not available.
     *
     * @param vertx             vertx instance
     * @param inputKafkaMessage input kafka message
     * @param moduleContext     module context
     * @param contextLogger     context logger
     * @param contextReqs       required objects for context
     * @param mpfs3Client       the s3 client for mpf processing
     * @return this message adapter to allow processing to continue
     */
    public static Single<MessageAdapter> createAdapter(Vertx vertx, MPFKafkaMessageInternal inputKafkaMessage,
                                                       ModuleContext moduleContext, ContextLogger contextLogger,
                                                       MPFContextReqsCarrier contextReqs, MPFS3Client mpfs3Client) {
        MessageAdapterV1Impl messageAdapter = new MessageAdapterV1Impl(vertx, inputKafkaMessage, moduleContext,
                contextLogger, contextReqs, mpfs3Client);

        messageAdapter.messageLogger = Utils.createLogger(
                GlobalConstants.STARTUP_DATASPACE,
                GlobalConstants.STARTUP_EVENTNAME,
                GlobalConstants.LOGGER_OWNER_ID,
                MessageAdapterV1Impl.class,
                inputKafkaMessage.getDnpMessageHeaderInternal().getLicensePlate(),
                moduleContext);
        return messageAdapter.retrievePayload();
    }

    /**
     * Uploads the list of messages to their appropriate s3 buckets. Returns the list of messages
     * paired with the corresponding S3 Object ID's.
     *
     * @param mpfMessages the list of messages to upload.
     * @return a map of mpf message and s3 id.
     */
    @Override
    public Single<Map<String, MPFPayloadBase>> uploadMessagesToS3(List<MPFPayloadBase> mpfMessages) {
        return Observable.fromIterable(mpfMessages)
                .flatMapSingle(this::uploadMessageToS3)
                .toMap(Pair::getLeft, Pair::getRight);
    }

    /**
     * Uploads a single message to S3.
     *
     * @param message Message to upload
     * @return Pair of the S3 ID and the message that was uploaded
     */
    @Override
    public Single<Pair<String, MPFPayloadBase>> uploadMessageToS3(MPFPayloadBase message) {
        MessageInternal messageInternal = (MessageInternal) message;
        Single<String> s3Id;
        if (!MPFErrorHandlingUtil
                .isErrorMessageType(messageInternal.getMpfHeaderInternal().getInputMessageType(),
                        moduleContext.getAppName())) {
            s3Id = mpfs3Helper.saveMPFMessageToS3(Json.encode(messageInternal).get(),
                    messageInternal.getDnpMessageHeaderInternal(),
                    messageInternal.getMpfContextInternal().getMessageProcessingId(),
                    messageInternal.getMpfContextInternal().getVersion(),
                    mpfs3Client);
        } else {
            s3Id = Single.just(MessageUtils
                    .generateS3ObjectId(messageInternal.getMpfContextInternal().getMessageProcessingId(),
                            messageInternal.getMpfContextInternal().getVersion()));
        }
        return s3Id.map(id -> Pair.of(id, messageInternal));
    }

    /**
     * Creates the MPF Kafka Message Internal objects given a list of Message Internal objects
     * paired with their corresponding S3 Object ID's. Will return the kafka message internal object as a json.
     *
     * @param mpfMessages map of s3 object ID and message internal.
     * @param config      kafka configuration. used for getting topic name. deadLetterQueueName used for error
     * @return list of kafka wrapper object containing topic names and kafka json messages and message type.
     *     message type will be used to check for an error message.
     */
    @Override
    public Single<List<KafkaOutboundMessageWrapper>> createKafkaMessages(Map<String, MPFPayloadBase> mpfMessages,
                                                                         MPFKafkaConfig config) {
        return Observable.fromIterable(mpfMessages.entrySet())
                .flatMapSingle(entry -> createKafkaMessage(entry.getKey(), entry.getValue(), config))
                .toList();
    }

    /**
     * Creates the MPF Kafka Message objects given a list of MPF Payload objects
     * paired with their corresponding S3 Object ID's. Will return the kafka message object as a json.
     *
     * @param s3ObjectId S3 object ID for the message
     * @param message    Message to be published to Kafka
     * @param config     kafka configuration. used for getting topic name. deadLetterQueueName used for error
     * @return list of kafka wrapper object containing topic names and kafka json messages and message type.
     *     message type will be used to check for an error message.
     */
    @NotNull
    @Override
    public Single<KafkaOutboundMessageWrapper> createKafkaMessage(String s3ObjectId, MPFPayloadBase message,
                                                                  MPFKafkaConfig config) {
        MessageInternal messageInternal = (MessageInternal) message;

        MPFKafkaMessageInternal kafkaMessageInternal = new MPFKafkaMessageInternal();
        kafkaMessageInternal.setS3ObjectId(s3ObjectId);
        kafkaMessageInternal.setMpfHeaderInternal(messageInternal.getMpfHeaderInternal());
        kafkaMessageInternal.setDnpMessageHeaderInternal(messageInternal.getDnpMessageHeaderInternal());

        int kafkaStoragePayloadSize = MapUtils.getInteger(moduleContext.getConfigMap(), "kafkaStoragePayloadSize",
                MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT);
        int payloadSize = messageInternal.getPayload().length();
        messageLogger.debug(() -> "Payload size: " + payloadSize);
        if (payloadSize < kafkaStoragePayloadSize) {
            kafkaMessageInternal.setPayload(messageInternal.getPayload());
            kafkaMessageInternal.setMpfContextInternal(messageInternal.getMpfContextInternal());
            messageLogger.debug("Message size < {}. Storing message payload in kafka and S3. "
                    + "Object Id [{}]", kafkaStoragePayloadSize, kafkaMessageInternal.getS3ObjectId());
        } else {
            messageLogger.debug("Message size >= {}. Storing message payload only in S3. "
                    + "Object Id [{}]", kafkaStoragePayloadSize, kafkaMessageInternal.getS3ObjectId());
        }

        return getTopicName(config, kafkaMessageInternal)
                .map(topic -> getKafkaOutboundMessageWrapper(kafkaMessageInternal, topic));
    }

    /**
     * Creates the kafka outbound message wrapper.
     *
     * @param kafkaMessageInternal kafka internal message
     * @param topic                topic name
     * @return new kafka outbound message wrapper
     */
    private KafkaOutboundMessageWrapper getKafkaOutboundMessageWrapper(MPFKafkaMessageInternal kafkaMessageInternal,
                                                                       String topic) {
        return new KafkaOutboundMessageWrapper(topic,
                Json.encode(kafkaMessageInternal).orElseThrow(IllegalStateException::new),
                kafkaMessageInternal.getMpfHeaderInternal().getInputMessageType(), new PartitionGroupConfiguration());
    }

    /**
     * Retrieves the payload and stores the value on this adapter.
     * Retrieves the payload from the input kafka message, if it exists, or from s3.
     *
     * @return this message adapter to allow processing to continue
     */
    private Single<MessageAdapter> retrievePayload() {
        return inputKafkaMessage.getPayload() != null && inputKafkaMessage.getMpfContextInternal() != null
                ? retrievePayloadFromMessage()
                : retrievePayloadS3();
    }

    /**
     * Retrieves the payload from s3.
     *
     * @return this message adapter to allow processing to continue
     */
    private Single<MessageAdapter> retrievePayloadS3() {
        messageLogger.info("Retrieving message from s3 with object id: "
                + inputKafkaMessage.getS3ObjectId());

        return mpfs3Helper.getMPFMessageFromS3(inputKafkaMessage.getS3ObjectId(),
                        inputKafkaMessage.getDnpMessageHeaderInternal(),
                        mpfs3Client)
                .map(responseString -> Json.decodeValue(responseString, MessageInternal.class)
                        .map(decodedValue -> inputMessageInternal = decodedValue))
                .map(ign -> this);
    }

    /**
     * The method to create HeadersInternalRequestHeaderV2 based on DNP message header.
     *
     * @param dnpMessageHeaderInternal - dnp message header
     * @param mpfHeaderInternal        - MPF header
     * @param moduleContext            - module context
     * @return HeadersInternalRequestHeaderV2
     */
    private HeadersInternalRequestHeaderV2 getHeaderFromMessage(
            DNPMessageHeaderInternal dnpMessageHeaderInternal,
            MPFHeaderInternal mpfHeaderInternal,
            ModuleContext moduleContext, String messageServiceAndType) {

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
     * Retrieves the payload from the input kafka message.
     *
     * @return this message adapter to allow processing to continue
     */
    private Single<MessageAdapter> retrievePayloadFromMessage() {
        messageLogger.info("retrieving message from kafka message itself with object id: "
                + inputKafkaMessage.getS3ObjectId());
        var messageInternal = new MessageInternal();
        messageInternal.setMpfHeaderInternal(inputKafkaMessage.getMpfHeaderInternal());
        messageInternal.setDnpMessageHeaderInternal(inputKafkaMessage.getDnpMessageHeaderInternal());
        messageInternal.setPayload(inputKafkaMessage.getPayload());
        messageInternal.setMpfContextInternal(inputKafkaMessage.getMpfContextInternal());
        inputMessageInternal = messageInternal;
        return Single.just(this);
    }

    /**
     * Captures the kafka throttle metric. How long it took to process the kafka message.
     * Processing end time - processing start time.
     *
     * @return this message adapter to allow processing to continue
     */
    @Override
    public Single<MessageAdapter> captureKafkaThrottleMetric() {
        kafkaMetricThrottle
                .record(MessageUtils.getTimeNow() - inputKafkaMessage.getMpfHeaderInternal().getPublishTime());
        return Single.just(this);
    }

    @Override
    public boolean shouldMessageBeSkipped() {
        return inputMessageInternal.getMpfHeaderInternal().getNeedSkip();
    }

    @Override
    public void setSkipMessage(boolean skipMessage) {
        inputMessageInternal.getMpfHeaderInternal().setNeedSkip(skipMessage);
    }

    @Override
    public String getMessageType() {
        return inputMessageInternal.getMpfHeaderInternal().getInputMessageType();
    }

    @Override
    public String getMessageService() {
        return inputKafkaMessage.getMpfHeaderInternal().getDestinationMessageService();
    }

    @Override
    public MPFMessageClass getMessageClass() {
        return inputMessageInternal.getMpfHeaderInternal().getMessageClass();
    }

    @Override
    public ContextLogger getMessageLogger() {
        return messageLogger;
    }

    @Override
    public String getS3ObjectId() {
        return inputKafkaMessage.getS3ObjectId();
    }

    @Override
    public void setConsumedTime() {
        inputMessageInternal.getMpfHeaderInternal().setConsumedTime(getTimeNow());
    }

    @Override
    public MPFPayloadBase cloneMessage() {
        return inputMessageInternal.clone();
    }

    @Override
    public MPFPayloadBase getMessage() {
        return inputMessageInternal;
    }

    @Override
    public Single<MPFPayloadBase> updateAndReturnMessageForError(Throwable error) {
        inputMessageInternal.getMpfHeaderInternal()
                .setInputMessageType(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName()));
        return Single.just(inputMessageInternal);
    }

    @Override
    public String getContextualOwner() {
        return inputMessageInternal.getDnpMessageHeaderInternal().getContextualOwner();
    }

    @Override
    public String getDefaultMessageHandlerOwner() {
        return getContextualOwner();
    }

    @Override
    public boolean hasMessageFlowState() {
        return false;
    }

    /**
     * Retrieves the topic name. If message is an error, topic name is deadLetterQueue name.
     * Otherwise, fetch it from the config retriever.
     *
     * @param config                  kafka configuration
     * @param mpfKafkaMessageInternal kafka message to fetch topic name for
     * @return topic name
     */
    private Single<String> getTopicName(MPFKafkaConfig config, MPFKafkaMessageInternal mpfKafkaMessageInternal) {
        String inputMessageType = getMessageType();
        String deadLetterQueueName = config.getDeadletterQueueTopicName();
        if (MPFErrorHandlingUtil.isErrorMessageType(inputMessageType, moduleContext.getAppName())) {
            messageLogger.info(String.format("Getting dead letter queue name '%s' for failed message",
                    deadLetterQueueName));
            return StringUtils.isEmpty(deadLetterQueueName)
                    ? Single.just(deadLetterQueueName)
                    : Single.just(TLMPFKafkaUtils.convertMPFTopicFQNToKafkaTopic(deadLetterQueueName));
        } else {
            return getKafkaTopicName(mpfKafkaMessageInternal);
        }
    }

    /**
     * Fetches the kafka topic name.
     *
     * @param kafkaMessageInternal - MessageInternal
     * @return Single of kafka topic name
     */
    public static Single<String> getKafkaTopicName(MPFKafkaMessageInternal kafkaMessageInternal) {
        MPFHeaderInternal mpfHeaderInternal = kafkaMessageInternal.getMpfHeaderInternal();
        return MessageUtils.getKafkaTopicForMessage(mpfHeaderInternal.getMessageClass().equals(MPFMessageClass.FACT),
                mpfHeaderInternal.getInputMessageType(),
                mpfHeaderInternal.getDestinationMessageService());
    }

    /**
     * Process the message. Calls processMessage on the message processor after creating the
     * MPFIntermediateMessage object.
     *
     * @param payload   message payload
     * @param processor processor to send message to
     * @return list of mpf payload responses
     */
    @Override
    public Single<List<MPFPayloadBase>> processMessage(MPFPayloadBase payload, TLMessageProcessor processor) {
        return processor.validateIntermediateMessage(payload)
                .andThen(Single.defer(() -> processor.processMessage(
                        new MPFIntermediateMessageV1((MessageInternal) payload,
                                buildMpfContext((MessageInternal) payload), contextReqs))));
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
                .withMpfStack(MessageUtils.buildMpfStack(messageInternal.getMpfContextInternal().getMpfStackInternal()))
                .build();
    }

    /**
     * Builds the TLContext.
     *
     * @param messageProcessor message processor
     * @param messageInternal  message being sent
     * @param mpfContext       mpf context
     * @return tl context
     */
    private Maybe<TLContext> buildContext(TLMessageProcessor messageProcessor, MessageInternal messageInternal,
                                          MPFContext mpfContext) {
        DnpContextBuilder.BuilderType builderType;
        if (messageProcessor instanceof DnpMessageProcessorNonRxV1) {
            builderType = DnpContextBuilder.BuilderType.NON_RX;

        } else if (messageProcessor instanceof DnpMessageProcessorRxV1) {
            builderType = DnpContextBuilder.BuilderType.RX;

        } else if (messageProcessor instanceof DnpMessageProcessorJsV1) {
            builderType = DnpContextBuilder.BuilderType.JS;

        } else {
            throw new IllegalArgumentException("Invalid message processor");
        }

        return buildTlContextMaybe(builderType, messageProcessor, messageInternal, mpfContext);
    }

    /**
     * Build the DnpContext for the message processor, using the type of processor passed in.
     *
     * @param type             Type of message processor. Values are NON_RX, RX, and JS
     * @param messageProcessor message processor
     * @param messageInternal  message being sent
     * @param mpfContext       mpf context
     * @return Built DNPContext stored in a Maybe
     */
    private Maybe<TLContext> buildTlContextMaybe(DnpContextBuilder.BuilderType type,
                                                 TLMessageProcessor messageProcessor, MessageInternal messageInternal,
                                                 MPFContext mpfContext) {
        var headers = getHeaderFromMessage(messageInternal.getDnpMessageHeaderInternal(),
                messageInternal.getMpfHeaderInternal(), moduleContext, messageProcessor.getName());
        ContextLogger logger = createLoggerForHandler(headers,
                messageProcessor.getClass().getSimpleName(),
                moduleContext);
        logger.debug("Message Service and Type: " + headers.getEventName());
        return DnpContextBuilder.ofType(type)
                .withConfig(JsonObject.of(moduleContext.getConfigMap()))
                .withHeader(headers)
                .withLogger(logger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withVaultKeyLoader(contextReqs.getVaultKeyLoader())
                // TODO(TLNK-22453) use MemcachedClientDelegateMap from TLApplicationVerticle
                //  to support memcache client
                .withMemcachedClientDelegateMap(new ConcurrentHashMap<>())
                .withMpfContext(mpfContext)
                .withPolicyVerifier(contextReqs.getPolicyVerifier())
                .withPrefixLookupManager(contextReqs.getPrefixLookupManager())
                .withJsContextPoolSupplier(contextReqs.getPoolSupplier())
                .build()
                .cache();
    }
}
