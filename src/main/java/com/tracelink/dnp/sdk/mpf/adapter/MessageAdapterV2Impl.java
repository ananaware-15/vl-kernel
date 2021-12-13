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
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v1.js.DnpMessageProcessorJsV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpMessageProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpMessageProcessorRxV1;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;

import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import io.micrometer.core.instrument.DistributionSummary;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createLoggerForHandler;

/**
 * Message adapter for version 2 of MPF.
 * Created by itopping on 23Nov2021
 */
public class MessageAdapterV2Impl implements MessageAdapter {

    private final ModuleContext moduleContext;
    private final MPFS3Helper mpfS3Helper;

    private Message incomingMessage;
    private DistributionSummary kafkaMetricThrottle;
    private ContextLogger messageLogger;
    private Vertx vertx;
    private MPFContextReqsCarrier contextReqs;

    /**
     * Constructor for V1 message adapter.
     *
     * @param vertx           vertx instance
     * @param incomingMessage Incoming message from Kafka
     * @param moduleContext   module context
     * @param contextLogger   context logger
     * @param contextReqs     required objects for context
     */
    private MessageAdapterV2Impl(Vertx vertx, Message incomingMessage, ModuleContext moduleContext,
                                 ContextLogger contextLogger, MPFContextReqsCarrier contextReqs) {
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        kafkaMetricThrottle = metricRegistry.summary(MPFKafkaConsumer.class, "kafka.throttle.time");
        this.mpfS3Helper = new MPFS3Helper(contextLogger, moduleContext, vertx);

        this.incomingMessage = incomingMessage;
        this.moduleContext = moduleContext;
        this.vertx = vertx;
        this.contextReqs = contextReqs;
    }

    /**
     * Constructor for V2 Message Adapter, for use when just uploading a file to S3 and nothing else.
     *
     * @param mpfS3Helper   Existing S3 helper
     * @param moduleContext module context
     * @param contextReqs contextReqs
     * @param messageLogger logger
     */
    private MessageAdapterV2Impl(MPFS3Helper mpfS3Helper, ModuleContext moduleContext,
                                 MPFContextReqsCarrier contextReqs, ContextLogger messageLogger) {
        this.mpfS3Helper = mpfS3Helper;
        this.moduleContext = moduleContext;
        this.contextReqs = contextReqs;
        this.messageLogger = messageLogger;
    }

    /**
     * Initialization of the message adapter. Retrieves the payload from the message if available,
     * and from s3 if not available.
     *
     * @param vertx           vertx instance
     * @param incomingMessage Incoming message from Kafka
     * @param moduleContext   module context
     * @param contextLogger   context logger
     * @param contextReqs     required objects for context
     * @return this message adapter to allow processing to continue
     */
    public static Single<MessageAdapter> createAdapter(Vertx vertx, Message incomingMessage,
                                                       ModuleContext moduleContext, ContextLogger contextLogger,
                                                       MPFContextReqsCarrier contextReqs) {
        MessageAdapterV2Impl messageAdapter = new MessageAdapterV2Impl(vertx, incomingMessage, moduleContext,
                contextLogger, contextReqs);

        messageAdapter.messageLogger = Utils.createLogger(
                GlobalConstants.STARTUP_EVENTNAME,
                GlobalConstants.STARTUP_DATASPACE,
                GlobalConstants.LOGGER_OWNER_ID,
                MessageAdapterV1Impl.class,
                incomingMessage.getContext().getHeaders().getLicensePlate(),
                moduleContext);
        return messageAdapter.retrievePayload();
    }

    /**
     * Initialization of the message adapter. Only initializes bare minimum to upload messages to S3 and Kafka
     *
     * @param s3Helper      Existing S3 helper
     * @param moduleContext module context
     * @param contextReqs   contextReqs
     * @param messageLogger logger
     * @return this message adapter to allow processing to continue
     */
    public static Single<MessageAdapter> createUploadMessageAdapter(MPFS3Helper s3Helper, ModuleContext moduleContext,
                                                                    MPFContextReqsCarrier contextReqs,
                                                                    ContextLogger messageLogger) {
        return Single.just(new MessageAdapterV2Impl(s3Helper, moduleContext, contextReqs, messageLogger));
    }

    /**
     * Uploads the list of messages to their appropriate s3 buckets. Returns the list of messages
     * paired with the corresponding S3 Object ID's.
     *
     * @param mpfMessages the list of messages to upload.
     * @return a map of s3 id and mpf message.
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
        Message uploadMessage = (Message) message;
        Single<String> s3Id;

        if (!MPFErrorHandlingUtil.isErrorMessageType(uploadMessage.getMessageType(),
                moduleContext.getAppName())) {
            DNPMessageHeaderInternal dnpMessageHeaderInternal = MessageUtils.createDNPMessageHeader(
                    uploadMessage.getContext().getHeaders());
            s3Id = mpfS3Helper.saveMPFMessageToS3(
                    Json.encode(message).get(),
                    dnpMessageHeaderInternal,
                    uploadMessage.getMessageProcessingId(), 1,
                    MessageUtils.getHeadersFromMessage(dnpMessageHeaderInternal, uploadMessage.getMessageType(),
                            moduleContext, uploadMessage.getMessageService()),
                    contextReqs);
            //TODO Update this once S3 object version numbering is figured out for V2
        } else {
            s3Id = Single.just(
                    MessageUtils.generateS3ObjectId(uploadMessage.getMessageProcessingId(), 1));
            //TODO Update this once S3 object version numbering is figured out for V2
        }

        return s3Id.map(id -> Pair.of(id, message));
    }

    /**
     * Creates the MPF Kafka Message objects given a list of MPF Payload objects
     * paired with their corresponding S3 Object ID's. Will return the kafka message object as a json.
     *
     * @param mpfMessages map of s3 object ID and message.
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
        Message outgoingMessage = (Message) message;

        outgoingMessage.setS3MessageFile(s3ObjectId);
        int kafkaStoragePayloadSize = MapUtils.getInteger(moduleContext.getConfigMap(), "kafkaStoragePayloadSize",
                MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT);
        int payloadSize = outgoingMessage.getPayload().length();

        messageLogger.debug(() -> "Payload size: " + payloadSize);
        if (payloadSize < kafkaStoragePayloadSize) {
            messageLogger.debug("Message size < {}. Storing message payload in kafka and S3. "
                    + "Object Id [{}]", kafkaStoragePayloadSize, s3ObjectId);
        } else {
            outgoingMessage.setPayload(null);
            outgoingMessage.setS3Details(null);
            messageLogger.debug("Message size >= {}. Storing message payload only in S3. "
                    + "Object Id [{}]", kafkaStoragePayloadSize, s3ObjectId);
        }

        return getTopicName(config, (Message) message)
                .map(topic -> getKafkaOutboundMessageWrapper(outgoingMessage, topic));
    }

    /**
     * Retrieves the topic name. If message is an error, topic name is deadLetterQueue name.
     * Otherwise, fetch it from the config retriever.
     *
     * @param config          kafka configuration
     * @param outgoingMessage Message to fetch topic name for
     * @return topic name
     */
    private Single<String> getTopicName(MPFKafkaConfig config, Message outgoingMessage) {
        String inputMessageType = getMessageType();
        if (config != null && MPFErrorHandlingUtil.isErrorMessageType(inputMessageType, moduleContext.getAppName())) {
            messageLogger.info(String.format("Getting dead letter queue name '%s' for failed message",
                    config.getDeadletterQueueTopicName()));
            return Single.just(config.getDeadletterQueueTopicName());
        } else {
            return getKafkaTopicName(outgoingMessage);
        }
    }

    /**
     * Fetches the kafka topic name.
     *
     * @param outgoingMessage - Message to fetch name for
     * @return Single of kafka topic name
     */
    public static Single<String> getKafkaTopicName(Message outgoingMessage) {
        return MessageUtils.getKafkaTopicForMessage(outgoingMessage.getMessageClass().equals(MPFMessageClass.FACT),
                outgoingMessage.getMessageType(),
                outgoingMessage.getMessageService());
    }

    /**
     * Creates the kafka outbound message wrapper.
     *
     * @param outgoingMessage Outgoing message
     * @param topic           topic name
     * @return new kafka outbound message wrapper
     */
    private KafkaOutboundMessageWrapper getKafkaOutboundMessageWrapper(Message outgoingMessage,
                                                                       String topic) {
        return new KafkaOutboundMessageWrapper(topic,
                Json.encode(outgoingMessage).orElseThrow(IllegalStateException::new),
                outgoingMessage.getMessageType());
    }

    /**
     * Retrieves the payload and stores the value no this adapter.
     * Retrieves the payload from the input kafka message, if it exists, or from s3.
     *
     * @return this message adapter to allow processing to continue
     */
    private Single<MessageAdapter> retrievePayload() {
        return incomingMessage.getPayload() != null && incomingMessage.getS3Details() != null
                ? Single.just(this)
                : retrievePayloadS3();
    }

    /**
     * Retrieves the payload from s3.
     *
     * @return this message adapter to allow processing to continue
     */
    private Single<MessageAdapter> retrievePayloadS3() {
        messageLogger.info("Retrieving message from s3 with object id: " + incomingMessage.getS3MessageFile());

        return mpfS3Helper.getMPFMessageFromS3(incomingMessage.getS3MessageFile(),
                        incomingMessage.getContext().getHeaders(),
                        //TODO Replace MessageUtils.createDNPMessageHeader once we get rid of DNPMessageHeaderInternal
                        contextReqs, MessageUtils.createDNPMessageHeader(incomingMessage.getContext().getHeaders()))
                .map(responseString -> Json.decodeValue(responseString, Message.class)
                        .map(decodedValue -> incomingMessage = decodedValue))
                .map(ign -> this);
    }

    /**
     * Captures the kafka throttle metric. How long it took to process the kafka message.
     * Processing end time - processing start time.
     *
     * @return this message adapter to allow processing to continue
     */
    @Override
    public Single<MessageAdapter> captureKafkaThrottleMetric() {
        kafkaMetricThrottle.record(MessageUtils.getTimeNow() - incomingMessage.getMessagePublishedTime());
        return Single.just(this);
    }

    @Override
    public boolean shouldMessageBeSkipped() {
//        return inputMessageInternal.getMpfHeaderInternal().getNeedSkip();
        return false;
        //TODO implement me
    }

    @Override
    public void setSkipMessage(boolean skipMessage) {
//        inputMessageInternal.getMpfHeaderInternal().setNeedSkip(skipMessage);
        //TODO implement me
    }

    @Override
    public String getMessageType() {
        return incomingMessage.getMessageType();
    }

    @Override
    public String getMessageService() {
        return incomingMessage.getMessageService();
    }

    @Override
    public MPFMessageClass getMessageClass() {
        return incomingMessage.getMessageClass();
    }

    @Override
    public ContextLogger getMessageLogger() {
        return messageLogger;
    }

    @Override
    public String getS3ObjectId() {
        return incomingMessage.getS3MessageFile();
    }

    @Override
    public void setConsumedTime() {
//        inputMessageInternal.getMpfHeaderInternal().setConsumedTime(getTimeNow());
        //TODO implement me
    }

    @Override
    public MPFPayloadBase cloneMessage() {
        return incomingMessage.clone();
    }

    @Override
    public MPFPayloadBase getMessage() {
        return incomingMessage;
    }

    @Override
    public void setMessageTypeForError(String errorMessageType) {
        incomingMessage.setMessageType(errorMessageType);
    }

    @Override
    public String getContextualOwner() {
        return incomingMessage.getContext().getHeaders().getContextualOwner();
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
//        MPFContext mpfContext = MessageUtils.buildMpfContext((Message) payload);
//        Maybe<TLContext> context = buildContext(processor, mpfContext);
//        return processor.processMessage(new MPFIntermediateMessage((Message) payload, context, mpfContext));
        return Single.just(new ArrayList<>());
        //TODO Overhaul this for V2
    }

    /**
     * Builds the TLContext.
     *
     * @param messageProcessor message processor
     * @param mpfContext       mpf context
     * @return tl context
     */
    private Maybe<TLContext> buildContext(TLMessageProcessor messageProcessor,
                                          MPFContext mpfContext) {
        DnpContextBuilder.BuilderType builderType;
        if (messageProcessor instanceof DnpMessageProcessorNonRxV1) {
            builderType = DnpContextBuilder.BuilderType.NON_RX;
            //TODO Remove NonRx handlers for V2
        } else if (messageProcessor instanceof DnpMessageProcessorRxV1) {
            builderType = DnpContextBuilder.BuilderType.RX;

        } else if (messageProcessor instanceof DnpMessageProcessorJsV1) {
            builderType = DnpContextBuilder.BuilderType.JS;

        } else {
            throw new IllegalArgumentException("Invalid message processor");
        }

        return buildTlContextMaybe(builderType, messageProcessor, mpfContext);
    }

    /**
     * Build the DnpContext for the message processor, using the type of processor passed in.
     *
     * @param type             Type of message processor. Values are NON_RX, RX, and JS
     * @param messageProcessor message processor
     * @param mpfContext       mpf context
     * @return Built DNPContext stored in a Maybe
     */
    private Maybe<TLContext> buildTlContextMaybe(DnpContextBuilder.BuilderType type,
                                                 TLMessageProcessor messageProcessor,
                                                 MPFContext mpfContext) {
        ContextLogger logger = createLoggerForHandler(incomingMessage.getContext().getHeaders(),
                messageProcessor.getClass().getSimpleName(), moduleContext);

        logger.debug(() -> "Message Service and Type: " + incomingMessage.getContext().getHeaders().getEventName());

        return DnpContextBuilder.ofType(type)
                .withConfig(JsonObject.of(moduleContext.getConfigMap()))
                .withHeader(incomingMessage.getContext().getHeaders())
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
                .build();
    }
}
