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
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v1.js.DnpActivityProcessorJsV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.js.DnpDeciderProcessorJsV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.js.DnpNotificationProcessorJsV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpActivityProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpDeciderProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpNotificationProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpActivityProcessorRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpDeciderProcessorRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpNotificationProcessorRxV1;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessage;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadInterface;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createLoggerForHandler;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getTimeNow;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MAX_PAYLOAD_SIZE_KAFKA_STORAGE;
import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;

/**
 * Created by alyman on 27Oct2021
 */
public class MessageAdapterV1 implements MessageAdapter {

    private ModuleContext moduleContext;
    private MPFKafkaMessageInternal inputKafkaMessage;
    private MessageInternal inputMessageInternal;

    private final DistributionSummary kafkaMetricRecordSize;
    private final DistributionSummary kafkaMetricThrottle;
    private final MPFS3Helper mpfs3Helper;
    private final ContextLogger contextLogger;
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
     */
    public MessageAdapterV1(Vertx vertx, MPFKafkaMessageInternal inputKafkaMessage, ModuleContext moduleContext,
                            ContextLogger contextLogger, MPFContextReqsCarrier contextReqs) {
        this.inputKafkaMessage = inputKafkaMessage;
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        kafkaMetricRecordSize = metricRegistry.summary(MPFKafkaConsumer.class, "kafka.request.size.bytes");
        kafkaMetricThrottle = metricRegistry.summary(MPFKafkaConsumer.class, "kafka.throttle.time");
        this.mpfs3Helper = new MPFS3HelperImpl(contextLogger, moduleContext, vertx);
        this.moduleContext = moduleContext;
        this.contextLogger = contextLogger;
        this.vertx = vertx;
        this.contextReqs = contextReqs;
    }

    /**
     * Initialization of the message adapter. Retrieves the payload from the message if available,
     * and from s3 if not available.
     *
     * @return this message adapter to allow processing to continue
     */
    public Single<MessageAdapter> init() {
        return retrievePayload();
    }

    /**
     * Uploads the list of messages to their appropriate s3 buckets. Returns the list of messages
     * paired with the corresponding S3 Object ID's.
     *
     * @param mpfMessages the list of messages to upload.
     * @return a list of pairs of mpf message and s3 id.
     */
    @Override
    public Single<List<Pair<MPFPayloadInterface, String>>> uploadTos3(List<MPFPayloadInterface> mpfMessages) {
        return Observable.fromIterable(mpfMessages)
                .flatMapSingle(message -> {
                    MessageInternal messageInternal = (MessageInternal) message;
                    Single<String> s3Id;
                    if (!MPFErrorHandlingUtil
                            .isErrorMessageType(messageInternal.getMpfHeaderInternal().getInputMessageType(),
                                    moduleContext.getAppName())) {
                        Timer.Sample sample = Timer.start();
                        s3Id = mpfs3Helper.saveMPFMessageToS3(Json.encode(messageInternal).get(),
                                messageInternal.getDnpMessageHeaderInternal(),
                                messageInternal.getMpfContextInternal().getMessageProcessingId(),
                                messageInternal.getMpfContextInternal().getVersion(), sample);
                    } else {
                        s3Id = Single.just(MessageUtils
                                .generateS3ObjectId(messageInternal.getMpfContextInternal().getMessageProcessingId(),
                                        messageInternal.getMpfContextInternal().getVersion()));
                    }
                    return s3Id.map(id -> Pair.of((MPFPayloadInterface) messageInternal, id));
                }).toList();
    }

    /**
     * Creates the MPF Kafka Message Internal objects given a list of Message Internal objects
     * paired with their corresponding S3 Object ID's. Will return the kafka message internal object as a json.
     *
     * @param mpfMessages pair of message internal and s3 object ID.
     * @param config      kafka configuration. used for getting topic name. deadLetterQueueName used for error
     * @return list of triples of topic names and kafka json messages and message type.
     *     message type will be used to check for an error message.
     */
    @Override
    public Single<List<Triple<String, String, String>>> createMpfKafkaMessage(
            List<Pair<MPFPayloadInterface, String>> mpfMessages,
            MPFKafkaConfig config) {
        return Observable.fromIterable(mpfMessages).map(pair -> {
            MessageInternal messageInternal = (MessageInternal) pair.getLeft();
            String s3ObjectId = pair.getRight();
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
        }).flatMapSingle(kafkaMessageInternal -> getTopicName(config, kafkaMessageInternal).map(topic ->
                Triple.of(topic, Json.encode(kafkaMessageInternal).orElseThrow(IllegalStateException::new),
                        kafkaMessageInternal.getMpfHeaderInternal().getInputMessageType()))).toList();
    }

    /**
     * Retrieves the payload and stores the value no this adapter.
     * Retrieves the payload from the input kafka message, if it exists, or from s3.
     *
     * @return this message adapter to allow processing to continue
     */
    private Single<MessageAdapter> retrievePayload() {
        messageLogger = Utils.createLogger(GlobalConstants.STARTUP_EVENTNAME, GlobalConstants.STARTUP_DATASPACE,
                GlobalConstants.LOGGER_OWNER_ID, this.getClass(),
                inputKafkaMessage.getDnpMessageHeaderInternal().getLicensePlate(), moduleContext);
        if (inputKafkaMessage.getPayload() != null
                && inputKafkaMessage.getMpfContextInternal() != null) {
            return retrievePayloadFromMessage();
        } else {
            return retrievePayloadS3();
        }
    }

    /**
     * Retrieves the payload from s3.
     *
     * @return this message adapter to allow processing to continue
     */
    private Single<MessageAdapter> retrievePayloadS3() {
        messageLogger.info("retrieving message from s3 with object id: "
                + inputKafkaMessage.getS3ObjectId());
        Timer.Sample sample = Timer.start();

        return mpfs3Helper.getMPFMessageFromS3(inputKafkaMessage.getS3ObjectId(),
                getHeadersFromMessage(inputKafkaMessage, moduleContext), contextReqs,
                inputMessageInternal.getDnpMessageHeaderInternal(), sample).map(responseString ->
                inputMessageInternal = io.vertx.core.json.Json.decodeValue(responseString, MessageInternal.class))
                .map(ign -> this);
    }

    /**
     * The method to create HeadersInternalRequestHeaderV2 based on DNP message header.
     *
     * @param messageInternal - Internal Kafka message
     * @param moduleContext   - Module context
     * @return HeadersInternalRequestHeaderV2
     */
    public HeadersInternalRequestHeaderV2 getHeadersFromMessage(MPFKafkaMessageInternal messageInternal,
                                                                ModuleContext moduleContext) {
        return getHeadersFromMessage(
                messageInternal.getDnpMessageHeaderInternal(),
                messageInternal.getMpfHeaderInternal(),
                moduleContext);
    }

    /**
     * The method to create HeadersInternalRequestHeaderV2 based on DNP message header.
     *
     * @param dnpMessageHeaderInternal - dnp message header
     * @param mpfHeaderInternal        - MPF header
     * @param moduleContext            - module context
     * @return HeadersInternalRequestHeaderV2
     */
    private HeadersInternalRequestHeaderV2 getHeadersFromMessage(
            DNPMessageHeaderInternal dnpMessageHeaderInternal,
            MPFHeaderInternal mpfHeaderInternal,
            ModuleContext moduleContext) {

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
                .withEventName(StringUtils.EMPTY)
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
    public boolean skipMessage() {
        return inputMessageInternal.getMpfHeaderInternal().getNeedSkip();
    }

    @Override
    public void setSkipMessage(boolean skipMessage) {
        inputMessageInternal.getMpfHeaderInternal().setNeedSkip(skipMessage);
    }

    @Override
    public String getInputMessageType() {
        return inputMessageInternal.getMpfHeaderInternal().getInputMessageType();
    }

    @Override
    public String getDestinationMessageService() {
        return inputMessageInternal.getMpfHeaderInternal().getDestinationMessageService();
    }

    @Override
    public MPFMessageClass getMessageClass() {
        return inputMessageInternal.getMpfHeaderInternal().getMessageClass();
    }

    @Override
    public DNPMessageHeaderInternal getDnpMessageHeaderInternal() {
        return inputKafkaMessage.getDnpMessageHeaderInternal();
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
    public MPFPayloadInterface cloneMessage() {
        return inputMessageInternal.clone();
    }

    @Override
    public MPFPayloadInterface getMessage() {
        return inputMessageInternal;
    }

    @Override
    public void setInputMessageTypeForError(String inputMessageType) {
        inputMessageInternal.getMpfHeaderInternal().setInputMessageType(inputMessageType);
    }

    @Override
    public String getContextualOwner() {
        return inputMessageInternal.getDnpMessageHeaderInternal().getContextualOwner();
    }

    /**
     * Retrieves the topic name. If message is an error, topic name is deadLetterQueue name.
     * Other wise fetch it from the config retriever.
     *
     * @param config                  kafka configuration
     * @param mpfKafkaMessageInternal kafka message to fetch topic name for
     * @return topic name
     */
    private Single<String> getTopicName(MPFKafkaConfig config, MPFKafkaMessageInternal mpfKafkaMessageInternal) {
        String inputMessageType = getInputMessageType();
        String deadLetterQueueName = config.getDeadletterQueueTopicName();
        if (MPFErrorHandlingUtil.isErrorMessageType(inputMessageType, moduleContext.getAppName())) {
            messageLogger.info(String.format("Moving failed message to dead letter queue : %s",
                    deadLetterQueueName));
            return Single.just(config.getDeadletterQueueTopicName());
        } else {
            return MessageUtils.getKafkaTopicName(mpfKafkaMessageInternal);
        }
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
    public Single<List<MPFPayloadInterface>> processMessage(
            MPFPayloadInterface payload, TLMessageProcessor processor) {
        MPFContext mpfContext = MessageUtils.buildMpfContext((MessageInternal) payload);
        Maybe<TLContext> context = buildContext(processor, (MessageInternal) payload, mpfContext);
        return processor.processMessage(new MPFIntermediateMessage((MessageInternal) payload, context, mpfContext));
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
        if (messageProcessor instanceof DnpDeciderProcessorNonRxV1
                || messageProcessor instanceof DnpActivityProcessorNonRxV1
                || messageProcessor instanceof DnpNotificationProcessorNonRxV1) {
            builderType = DnpContextBuilder.BuilderType.NON_RX;

        } else if (messageProcessor instanceof DnpDeciderProcessorRxV1
                || messageProcessor instanceof DnpActivityProcessorRxV1
                || messageProcessor instanceof DnpNotificationProcessorRxV1) {
            builderType = DnpContextBuilder.BuilderType.RX;

        } else if (messageProcessor instanceof DnpDeciderProcessorJsV1
                || messageProcessor instanceof DnpActivityProcessorJsV1
                || messageProcessor instanceof DnpNotificationProcessorJsV1) {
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
        var headers = MessageUtils.getHeadersFromMessage(messageInternal,
                moduleContext, messageProcessor.getName());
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
                .build();
    }
}
