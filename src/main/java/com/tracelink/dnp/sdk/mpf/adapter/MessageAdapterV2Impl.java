/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.adapter;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.AppMessageInfo;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.MessageServiceManagerTimerMessagePayloadV1;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.MessageSubscribingAppEntry;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.micrometer.core.instrument.DistributionSummary;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.jetbrains.annotations.NotNull;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getTimeNow;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.ENV_MANAGER_APP_NAME;

/**
 * Message adapter for version 2 of MPF.
 * Created by itopping on 23Nov2021
 */
public class MessageAdapterV2Impl implements MessageAdapter {
    private final ModuleContext moduleContext;
    private final MPFS3Helper mpfS3Helper;
    private final MPFS3Client mpfs3Client;

    private Message incomingMessage;
    private DistributionSummary kafkaMetricThrottle;
    private ContextLogger messageLogger;
    private final MPFContextReqsCarrier contextReqs;
    private boolean skipMessage = false;

    private static final String TIMER_MESSAGE_PAYLOAD_SCHEMA = "message-service-manager:timerMessagePayload:v1";

    /**
     * Constructor for V2 message adapter.
     *
     * @param vertx           vertx instance
     * @param incomingMessage Incoming message from Kafka
     * @param moduleContext   module context
     * @param contextLogger   context logger
     * @param contextReqs     required objects for context
     * @param mpfs3Client     the mpf s3 client
     */
    private MessageAdapterV2Impl(Vertx vertx, Message incomingMessage, ModuleContext moduleContext,
                                 ContextLogger contextLogger, MPFContextReqsCarrier contextReqs,
                                 MPFS3Client mpfs3Client) {
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        kafkaMetricThrottle = metricRegistry.summary(MPFKafkaConsumer.class, "kafka.throttle.time");
        this.mpfS3Helper = new MPFS3Helper(contextLogger, moduleContext, vertx);
        this.mpfs3Client = mpfs3Client;

        this.incomingMessage = incomingMessage;
        this.moduleContext = moduleContext;
        this.contextReqs = contextReqs;
    }

    /**
     * Constructor for V2 Message Adapter, for use when just uploading a file to S3 when using the S3ClientRx
     * and nothing else.
     *
     * @param mpfS3Helper   Existing S3 helper
     * @param moduleContext module context
     * @param contextReqs   contextReqs
     * @param messageLogger logger
     */
    private MessageAdapterV2Impl(MPFS3Helper mpfS3Helper, ModuleContext moduleContext,
                                 MPFContextReqsCarrier contextReqs, ContextLogger messageLogger) {
        this.mpfS3Helper = mpfS3Helper;
        this.moduleContext = moduleContext;
        this.contextReqs = contextReqs;
        this.messageLogger = messageLogger;
        this.mpfs3Client = null;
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
     * @param mpfs3Client     the mpf s3 client
     * @return this message adapter to allow processing to continue
     */
    public static Single<MessageAdapter> createAdapter(Vertx vertx, Message incomingMessage,
                                                       ModuleContext moduleContext, ContextLogger contextLogger,
                                                       MPFContextReqsCarrier contextReqs, MPFS3Client mpfs3Client) {
        MessageAdapterV2Impl messageAdapter = new MessageAdapterV2Impl(vertx, incomingMessage, moduleContext,
                contextLogger, contextReqs, mpfs3Client);

        messageAdapter.messageLogger = Utils.createLogger(
                GlobalConstants.STARTUP_DATASPACE,
                GlobalConstants.STARTUP_EVENTNAME,
                GlobalConstants.LOGGER_OWNER_ID,
                MessageAdapterV2Impl.class,
                incomingMessage.getContext().getHeaders().getLicensePlate(),
                moduleContext);
        return messageAdapter.retrievePayload();
    }

    /**
     * Initialization of the message adapter. Only initializes bare minimum to upload messages to Kafka. No s3 client
     * is initiated.
     *
     * @param s3Helper      Existing S3 helper
     * @param moduleContext module context
     * @param contextReqs   contextReqs
     * @param messageLogger logger
     * @return this message adapter to allow processing to continue
     */
    public static Single<MessageAdapterV2Impl> createUploadMessageAdapter(MPFS3Helper s3Helper,
                                                                          ModuleContext moduleContext,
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
     * @return Pair of the S3 key and the message that was uploaded
     */
    @Override
    public Single<Pair<String, MPFPayloadBase>> uploadMessageToS3(MPFPayloadBase message) {
        return updateMessagePayloadForUpload((Message) message)
                .flatMap(uploadMessage -> {
                    Single<String> s3Id;
                    if (!isErrorMessageForDLQ(uploadMessage)) {
                        s3Id = mpfS3Helper.saveMPFMessageToS3(Json.encode(message).get(),
                                uploadMessage.determineS3MessageKey(), mpfs3Client);
                    } else {
                        s3Id = Single.just(uploadMessage.determineS3MessageKey());
                    }
                    return s3Id.map(id -> Pair.of(id, message));
                });
    }

    /**
     * Upload a message to s3 using the worldview S3 client. Only for use in message client.
     *
     * @param moduleContext Module Context
     * @param message       Message object
     * @param clientRx      Worldview S3 client
     * @param mpfS3Helper   MPF S3 Helper
     * @return Pair of the S3 ID and the message that was uploaded
     */
    public Single<Pair<String, MPFPayloadBase>> uploadMessageToS3(ModuleContext moduleContext,
                                                                  MPFPayloadBase message,
                                                                  S3ClientRx clientRx,
                                                                  MPFS3Helper mpfS3Helper) {
        return updateMessagePayloadForUpload((Message) message, clientRx, mpfS3Helper)
                .flatMap(uploadMessage -> {
                    Single<String> s3Id;
                    if (!isErrorMessageForDLQ(uploadMessage)) {
                        s3Id = mpfS3Helper.saveMPFMessageToS3(Json.encode(message).get(),
                                uploadMessage.getContext().getHeaders().getContext().getOwnerId(),
                                uploadMessage.getMessageProcessingId(), uploadMessage.getMessageProcessingStartedTime(),
                                uploadMessage.getContext().getHeaders().getDataspace(), false,
                                clientRx);
                    } else {
                        s3Id = Single.just("");
                    }
                    return s3Id.map(id -> Pair.of(id, message));
                });
    }

    /**
     * Update any non-blank presigned url fields for a message payload being uploaded.
     *
     * @param message Message with payload to update.
     * @return Single of updated message.
     */
    private Single<Message> updateMessagePayloadForUpload(Message message) {
        return getPayloadToUpdateForUpload(message)
                .flatMap(payloadToUpdateAndSchemaName -> {
                    List<String> presignedUrlFields = MPFPayloadScanner.getInstance()
                            .findAllNonEmptyPresignedUrlFields(payloadToUpdateAndSchemaName.getLeft(),
                                    payloadToUpdateAndSchemaName.getRight(), messageLogger);
                    messageLogger.debug(() -> "Found presignedUrl fields " + presignedUrlFields + " for "
                                    + "payloadSchemaName " + payloadToUpdateAndSchemaName.getRight());
                    return mpfS3Helper.copyPresignedUrlsToMPFS3Location(presignedUrlFields,
                            payloadToUpdateAndSchemaName.getLeft(), message.getS3MessageKey(),
                            message.getContext().getPublishingOwnerId(), mpfs3Client);
                }).map(updatedPayload ->
                        (Message) message.withPayload(getUpdatedPayloadForUpload(message, updatedPayload)));
    }

    /**
     * Update any non-blank presigned url fields for a message payload being uploaded from the message client.
     *
     * @param message     Message to update
     * @param clientRx    Worldview S3 client
     * @param mpfS3Helper MPF S3 Helper
     * @return Single of updated message.
     */
    private Single<Message> updateMessagePayloadForUpload(Message message, S3ClientRx clientRx,
                                                          MPFS3Helper mpfS3Helper) {
        return getPayloadToUpdateForUpload(message)
                .flatMap(payloadToUpdateAndSchemaName -> {
                    List<String> presignedUrlFields = MPFPayloadScanner.getInstance()
                            .findAllNonEmptyPresignedUrlFields(payloadToUpdateAndSchemaName.getLeft(),
                                    payloadToUpdateAndSchemaName.getRight(), messageLogger);
                    messageLogger.debug(() -> "Found presignedUrl fields " + presignedUrlFields + " for "
                            + "payloadSchemaName " + payloadToUpdateAndSchemaName.getRight());
                    return mpfS3Helper.copyPresignedUrlsToMPFS3Location(presignedUrlFields,
                            payloadToUpdateAndSchemaName.getLeft(),
                            message.getMessageProcessingId(),
                            message.getContext().getHeaders().getContext().getOwnerId(),
                            message.getMessageProcessingStartedTime(), message.getContext().getHeaders().getDataspace(),
                            clientRx);
                }).map(updatedPayload ->
                        (Message) message.withPayload(getUpdatedPayloadForUpload(message, updatedPayload)));
    }

    /**
     * Get the message payload to update for presigned urls. This may be a nested/encoded field, such as for timers.
     *
     * @param message Message to get payload to update for.
     * @return Single pair of the payload to update as a generic object and its payloadSchemaName
     */
    private Single<Pair<HashMap<String, Object>, String>> getPayloadToUpdateForUpload(Message message) {
        return Single.fromCallable(() -> message.getPayloadSchemaName().equals(TIMER_MESSAGE_PAYLOAD_SCHEMA))
                .flatMap(isTimerPayload -> {
                    Single<Pair<HashMap<String, Object>, String>> payloadToUpdateAndSchemaName;
                    if (isTimerPayload) {
                        try {
                            MessageServiceManagerTimerMessagePayloadV1 timerPayload =
                                    Json.IMPL.decodeValueRelaxed(message.getPayload(),
                                            MessageServiceManagerTimerMessagePayloadV1.class).get();
                            GenericTLObject payloadToUpdate = Json.IMPL.decodeValueRelaxed(timerPayload.getData()
                                            .getPayload(), GenericTLObject.class).get();
                            payloadToUpdateAndSchemaName = MPFConfigRetriever.getInstance()
                                    .getConfigForMessageType(timerPayload.getData().getMessageType())
                                    .flatMap(messageType ->
                                            Single.just(Pair.of(payloadToUpdate, messageType.getPayloadSchemaName())));
                        } catch (Exception e) {
                            payloadToUpdateAndSchemaName = Single.error(new MPFBadRequestException("Failed to get "
                                    + "payload and schema of timer payload to update for presigned urls.", e));
                        }
                    } else {
                        payloadToUpdateAndSchemaName = Single.just(Pair.of(
                                Json.IMPL.decodeValueRelaxed(message.getPayload(), GenericTLObject.class).get(),
                                message.getPayloadSchemaName()));
                    }
                    return payloadToUpdateAndSchemaName;
                });
    }

    /**
     * Get the full message payload with the payload updated for the presigned urls.
     *
     * @param message             Message to get updated payload for.
     * @param updatedInnerPayload Updated payload. May be a nested field in the message payload, such as for timers.
     * @return Updated message payload.
     */
    private String getUpdatedPayloadForUpload(Message message, String updatedInnerPayload)
            throws MPFBadRequestException {
        String updatedPayload;
        if (message.getPayloadSchemaName().equals(TIMER_MESSAGE_PAYLOAD_SCHEMA)) {
            try {
                MessageServiceManagerTimerMessagePayloadV1 timerPayload =
                        Json.IMPL.decodeValueRelaxed(message.getPayload(),
                                MessageServiceManagerTimerMessagePayloadV1.class).get();
                timerPayload.getData().setPayload(updatedInnerPayload);
                updatedPayload = Json.encode(timerPayload).get();
            } catch (Exception e) {
                throw new MPFBadRequestException("Failed to update payload of timer for presigned urls.", e);
            }
        } else {
            updatedPayload = updatedInnerPayload;
        }
        return updatedPayload;
    }

    /**
     * Creates the MPF Kafka Message objects given a list of MPF Payload objects
     * paired with their corresponding S3 Object ID's. Will return the kafka message object as a json.
     *
     * @param mpfMessages map of s3 object ID and message.
     * @param config      kafka configuration. used for getting topic name. deadLetterQueueName used for error
     * @return list of kafka wrapper object containing topic names and kafka json messages and message type.
     *      message type will be used to check for an error message.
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
     *      message type will be used to check for an error message.
     */
    @NotNull
    @Override
    public Single<KafkaOutboundMessageWrapper> createKafkaMessage(String s3ObjectId, MPFPayloadBase message,
                                                                  MPFKafkaConfig config) {
        return Single.fromCallable(() -> {
            Message outgoingMessage = (Message) message;
            outgoingMessage.setS3MessageFile(outgoingMessage.getMessageProcessingId());
            outgoingMessage.setS3MessageKey(s3ObjectId);

            int kafkaStoragePayloadSize = MapUtils.getInteger(moduleContext.getConfigMap(), "kafkaStoragePayloadSize",
                    MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT);
            int payloadSize = outgoingMessage.getPayload().length();
            boolean isMessageForDLQ = isErrorMessageForDLQ(outgoingMessage);

            messageLogger.debug(() -> "Payload size: " + payloadSize);
            if (isMessageForDLQ) {
                messageLogger.debug(() -> "Message is being sent to DLQ. Storing message "
                        + "payload only in kafka. Message processing Id [" + outgoingMessage.getS3MessageFile() + "]");
                outgoingMessage.setStack(null);
                outgoingMessage.setRetrialConfiguration(null);
                outgoingMessage.setS3Details(null);
                outgoingMessage.setS3MessageFile(null);
            } else if (payloadSize < kafkaStoragePayloadSize) {
                messageLogger.debug("Message size < {}. Storing message payload in kafka and S3. "
                        + "Object Id [{}]", kafkaStoragePayloadSize, s3ObjectId);
            } else {
                outgoingMessage.setPayload(null);
                outgoingMessage.setS3Details(null);
                outgoingMessage.setStack(null);
                outgoingMessage.setRetrialConfiguration(null);
                messageLogger.debug("Message size >= {}. Storing message payload only in S3. "
                        + "Object Id [{}]", kafkaStoragePayloadSize, s3ObjectId);
            }
            return Pair.of(outgoingMessage, isMessageForDLQ);
        }).flatMap(outgoingMessageAndIsForDLQ -> getTopicName(config, outgoingMessageAndIsForDLQ.getLeft(),
                outgoingMessageAndIsForDLQ.getRight())
                .map(topic -> getKafkaOutboundMessageWrapper(outgoingMessageAndIsForDLQ.getLeft(), topic)));
    }

    /**
     * Retrieves the topic name. If message is an error, topic name is deadLetterQueue name.
     * Otherwise, fetch it from the config retriever.
     *
     * @param config          kafka configuration
     * @param outgoingMessage Message to fetch topic name for
     * @param isMessageForDLQ True if the message should be put in the configured dead letter queue. False otherwise.
     * @return kafka topic name
     */
    private Single<String> getTopicName(MPFKafkaConfig config, Message outgoingMessage, boolean isMessageForDLQ) {
        if (config != null && incomingMessage != null && isMessageForDLQ) {
            Single<String> deadLetterQueueName;
            if (StringUtils.isEmpty(config.getDeadletterQueueTopicName())) {
                messageLogger.info("No dead letter queue configured for pipeline {}, using {}'s dead letter queue.",
                        config.getConsumerGroupName(), ENV_MANAGER_APP_NAME);
                deadLetterQueueName = MPFConfigRetriever.getInstance()
                        .getConfigForAppMesssageInfo(ENV_MANAGER_APP_NAME, false)
                        .map(AppMessageInfo::getDeadLetterQueue)
                        .onErrorReturn(err -> {
                            messageLogger.warn("No dead letter has been configured for the environment");
                            return "";
                        });
            } else {
                deadLetterQueueName = Single.just(config.getDeadletterQueueTopicName());
            }
            return deadLetterQueueName.flatMap(deadLetterQueueTopicName ->
                    StringUtils.isNotBlank(deadLetterQueueTopicName)
                            ? Completable.fromAction(() ->
                                    messageLogger.info("Getting dead letter queue name '{}' for failed message",
                                            deadLetterQueueTopicName))
                            .andThen(Single.just(TLMPFKafkaUtils
                                    .convertMPFTopicFQNToKafkaTopic(deadLetterQueueTopicName)))
                            : Single.just(deadLetterQueueTopicName));
        } else {
            return getKafkaTopicName(outgoingMessage);
        }
    }

    /**
     * Return true if the given message is an error message that is intended for the DLQ
     *
     * @param outgoingMessage Message to determine whether it will be sent to the DLQ.
     * @return True if given message is intended to be sent to the DLQ. False otherwise.
     */
    private boolean isErrorMessageForDLQ(Message outgoingMessage) {
        return MPFErrorHandlingUtil.isErrorMessageType(outgoingMessage.getMessageType(),
                moduleContext.getAppName()) || (incomingMessage != null
                && MPFErrorHandlingUtil.isErrorMessageType(getMessageType(), moduleContext.getAppName()));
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
                outgoingMessage.getMessageType(), outgoingMessage.getMessageDelay());
    }

    /**
     * Retrieves the payload and stores the value no this adapter.
     * Retrieves the payload from the input kafka message, if it exists, or from s3.
     *
     * @return this message adapter to allow processing to continue
     */
    private Single<MessageAdapter> retrievePayload() {
        return (incomingMessage.getPayload() != null && incomingMessage.getS3Details() != null)
                || StringUtils.isBlank(incomingMessage.getS3MessageFile())
                ? Single.just(this)
                : retrievePayloadS3();
    }

    /**
     * Retrieves the payload from s3.
     *
     * @return this message adapter to allow processing to continue
     */
    private Single<MessageAdapter> retrievePayloadS3() {
        messageLogger.info("Retrieving message from s3 with object id: " + incomingMessage.determineS3MessageKey());

        return mpfS3Helper.getMPFMessageFromS3(incomingMessage.determineS3MessageKey(), mpfs3Client, messageLogger)
                .map(responseString -> Json.IMPL.decodeValueRelaxed(responseString, Message.class)
                        .map(decodedValue -> incomingMessage =
                                decodedValue.withS3MessageFile(incomingMessage.getS3MessageFile())))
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
        boolean isMessageFromDLQ = StringUtils.isBlank(incomingMessage.getS3MessageFile());
        if (isMessageFromDLQ) {
            setSkipMessage(true);
            messageLogger.warn("No s3 message file found for message with id {}, skipping message.",
                    incomingMessage.getMessageProcessingId());
        }
        return skipMessage;
    }

    @Override
    public void setSkipMessage(boolean skipMessage) {
        this.skipMessage = skipMessage;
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
        return incomingMessage.determineS3MessageKey();
    }

    @Override
    public void setConsumedTime() {
        incomingMessage.getS3Details().getSubscribingApps()
                .add(new MessageSubscribingAppEntry()
                        .withAppName(moduleContext.getAppName())
                        .withConsumedTime(getTimeNow()));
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
    public Single<MPFPayloadBase> updateAndReturnMessageForError(Throwable error) {
        return MPFErrorHandlingUtil.createMpfErrorMessageForDLQ(messageLogger, incomingMessage, error)
                .map(message -> {
                    incomingMessage.setMessageType(MPFErrorHandlingUtil
                            .getErrorMessageTypeFQN(moduleContext.getAppName()));
                    return message;
                });
    }

    @Override
    public String getContextualOwner() {
        return incomingMessage.getContext().getHeaders().getContextualOwner();
    }

    @Override
    public String getDefaultErrorMessageHandlerOwner() {
        String applicationOwner = getContextualOwner();
        if (CollectionUtils.isNotEmpty(incomingMessage.getStack())) {
            applicationOwner = incomingMessage.getStack().get(incomingMessage.getStack().size() - 1)
                    .getApplicationOwnerId(applicationOwner);
        }
        return applicationOwner;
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
                .andThen(Single.defer(() -> processor.processMessage(new MPFIntermediateMessageV2((Message) payload,
                        contextReqs))));
    }
}
