/*
 *  Copyright (C) 2025. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.adapter;

import com.tracelink.dnp.adminutils.memcached.TLMemcachedClient;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientConfig;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientRegistry;
import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageContext;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.MessageS3Detail;
import com.tracelink.dnp.adminutils.mpf.message.s3details.MessageSubscribingAppEntry;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFPoisonMessageException;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoAppMessageInfoTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroup;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFPartitionGroupInfoRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.MPFMessageStateHolder;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MetricUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_DONE_RESPONSE_TYPE;
import static com.tracelink.dnp.sdk.config.MPFConfigRetriever.APP_MESSAGE_INFO_TABLE;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.CONSUMER_BATCH_ID_KEY;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.CONSUMER_CLIENT_ID_KEY;
import static com.tracelink.dnp.sdk.mpf.message.MPFMessageStateHolder.MESSAGE_STATE_PREFIX;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_LIMIT;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.containsUUID;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.doesMessageFileExistInS3;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getLatestMessageStackEntry;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getTimeNow;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.trimLicensePlateIfNeeded;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.trimStack;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.KAFKA_THROTTLE_TIME_SUMMARY;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_TOO_LARGE_TO_BYPASS_S3_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_TYPE_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PARTITION_GROUP_INVALID_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PROCESS_MESSAGE_ERROR_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PROCESS_MESSAGE_SUCCESS_TIMER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.COLON_DELIMITER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_AUTHZ_TOKEN;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_MPFDLQ_MANAGER_SUPPORT;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.ENV_MANAGER_APP_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_44514_MPFDLQ_MANAGER_SUPPORT;

/**
 * Message adapter for version 2 of MPF.
 * Created by itopping on 23Nov2021
 */
public class MessageAdapterV2Impl implements MessageAdapter {
    private final ModuleContext moduleContext;
    private TLContext tlContext;
    private final MPFS3Helper mpfS3Helper;
    private Message incomingMessage;
    private final DefaultMetricRegistry metricRegistry;
    private DistributionSummary kafkaMetricThrottle;
    private final Counter invalidPartitionGroupsCounter;
    private ContextLogger messageLogger;
    private String consumerClientId;
    private String consumerBatchId;
    private final MPFContextReqsCarrier contextReqs;
    private boolean skipMessage = false;
    private boolean inconclusiveTransactionConfiguration = false;
    private MPFMessageStateHolder messageStateToUpdate;

    /**
     * Constructor for V2 message adapter.
     *
     * @param incomingMessage       Incoming message from Kafka
     * @param moduleContext         module context
     * @param contextLogger         context logger
     * @param contextReqs           required objects for context
     * @param preSignedUrlExpiry    Value to use for static bucket pre-signed URL expiry
     */
    private MessageAdapterV2Impl(Message incomingMessage, ModuleContext moduleContext,
                                 ContextLogger contextLogger, MPFContextReqsCarrier contextReqs,
                                 Integer preSignedUrlExpiry) {
        metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        kafkaMetricThrottle = metricRegistry.summary(MPFKafkaConsumer.class, KAFKA_THROTTLE_TIME_SUMMARY);
        invalidPartitionGroupsCounter = metricRegistry.counter(MPFKafkaProducer.class, PARTITION_GROUP_INVALID_COUNTER);
        this.mpfS3Helper = new MPFS3Helper(contextLogger, moduleContext, preSignedUrlExpiry);

        this.incomingMessage = incomingMessage;
        this.moduleContext = moduleContext;
        this.contextReqs = contextReqs;
        this.messageStateToUpdate = new MPFMessageStateHolder();
    }

    /**
     * Constructor for V2 Message Adapter, for use when just uploading a file to S3 when using the S3ClientRx
     * and nothing else.
     *
     * @param mpfS3Helper   Existing S3 helper
     * @param moduleContext module context
     * @param contextReqs   contextReqs
     * @param messageLogger logger
     * @param tlContext     TLContext for getting feature flag
     */
    private MessageAdapterV2Impl(MPFS3Helper mpfS3Helper, ModuleContext moduleContext,
                                 MPFContextReqsCarrier contextReqs, ContextLogger messageLogger, TLContext tlContext) {
        this.mpfS3Helper = mpfS3Helper;
        this.moduleContext = moduleContext;
        this.contextReqs = contextReqs;
        this.messageLogger = messageLogger;
        this.tlContext = tlContext;
        metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        invalidPartitionGroupsCounter = metricRegistry.counter(MPFKafkaProducer.class, PARTITION_GROUP_INVALID_COUNTER);
    }

    /**
     * Initialization of the message adapter.
     *
     * @param pipelineManager       Pipeline manager for app
     * @param incomingMessage       Incoming message from Kafka
     * @param consumerClientId      consumerClientID to track in logs
     * @param consumerBatchId       consumerBatchId to track in logs
     * @param preSignedUrlExpiry    Value to use for static bucket pre-signed URL expiry
     * @return this message adapter to allow processing to continue
     */
    public static Single<MessageAdapter> createAdapter(Message incomingMessage,
                                                       TLMessagePipelineManager pipelineManager,
                                                       String consumerClientId, String consumerBatchId,
                                                       Integer preSignedUrlExpiry) {
        return Single.fromCallable(() -> {
            MessageAdapterV2Impl messageAdapter = new MessageAdapterV2Impl(incomingMessage,
                    pipelineManager.getModuleContext(), pipelineManager.getContextLogger(),
                    pipelineManager.getContextReqs(), preSignedUrlExpiry);

            messageAdapter.messageLogger = Utils.createLogger(
                    GlobalConstants.STARTUP_DATASPACE,
                    GlobalConstants.STARTUP_EVENTNAME,
                    GlobalConstants.LOGGER_OWNER_ID,
                    MessageAdapterV2Impl.class,
                    incomingMessage.getContext().getHeaders().getLicensePlate(),
                    pipelineManager.getModuleContext());
            messageAdapter.messageLogger.addBusinessContext(CONSUMER_CLIENT_ID_KEY, consumerClientId);
            messageAdapter.messageLogger.addBusinessContext(CONSUMER_BATCH_ID_KEY, consumerBatchId);
            messageAdapter.consumerClientId = consumerClientId;
            messageAdapter.consumerBatchId = consumerBatchId;
            messageAdapter.tlContext = pipelineManager.getTLContext();
            return messageAdapter;
        });
    }

    /**
     * Initialization of the message adapter. Only initializes bare minimum to upload messages to Kafka. No s3 client
     * is initiated.
     *
     * @param s3Helper      Existing S3 helper
     * @param moduleContext module context
     * @param contextReqs   contextReqs
     * @param messageLogger logger
     * @param tlContext       TLContext for getting feature flag
     * @return this message adapter to allow processing to continue
     */
    public static Single<MessageAdapterV2Impl> createUploadMessageAdapter(MPFS3Helper s3Helper,
                                                                          ModuleContext moduleContext,
                                                                          MPFContextReqsCarrier contextReqs,
                                                                          ContextLogger messageLogger,
                                                                          TLContext tlContext) {
        return Single.just(new MessageAdapterV2Impl(s3Helper, moduleContext, contextReqs, messageLogger, tlContext));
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
        Message uploadMessage = trimLicensePlateIfNeeded(message, moduleContext, messageLogger);
        return Json.encode(message).toSingle()
                .map(encodedMsg -> {
                    int messageSize = encodedMsg.length();
                    uploadMessage.increaseTotalMessageSize(messageSize);
                    messageLogger.debug(() -> "Message file size: " + messageSize + " Total Message Size: "
                            + uploadMessage.getTotalMessageSize());
                    int kafkaStoragePayloadSize = getKafkaStoragePayloadSize();
                    boolean shouldSaveToS3 = true;
                    if (uploadMessage.isBypassS3()) {
                        if (messageSize < kafkaStoragePayloadSize) {
                            messageLogger.debug(() -> "Message size < " + kafkaStoragePayloadSize + " and message type "
                                    + uploadMessage.getMessageType() + " has bypassS3. Storing message payload only in "
                                    + "kafka and not S3. Object Id [" + uploadMessage.getS3MessageKey() + "]");
                            shouldSaveToS3 = false;
                        } else {
                            messageLogger.warn("Message type {} has bypassS3 as true, however, message file size {} "
                                            + ">= kafkaStoragePayloadSize {} for message with key {}, so the message "
                                            + "will be stored in both Kafka and S3.",
                                    uploadMessage.getMessageType(), messageSize, kafkaStoragePayloadSize,
                                    uploadMessage.getS3MessageKey());
                            metricRegistry.counter(MPFKafkaProducer.class, MESSAGE_TOO_LARGE_TO_BYPASS_S3_COUNTER,
                                    Pair.of(MESSAGE_TYPE_NAME_TAG, uploadMessage.getMessageType())).increment();
                        }
                    }
                    return shouldSaveToS3;
                })
                .flatMap(shouldSaveToS3 -> {
                    if (!shouldSaveToS3 || (!isDlqManagerSupported(tlContext) && isErrorMessageForDLQ(uploadMessage))) {
                        return Single.fromCallable(() -> {
                            uploadMessage.setS3VersionId(null);
                            return MessageKeyUtils.determineS3MessageKey(uploadMessage);
                        });
                    } else {
                        return mpfS3Helper.saveMPFMessageToS3(uploadMessage,
                                MessageKeyUtils.determineS3MessageKey(uploadMessage));
                    }
                })
                .map(id -> Pair.of(id, message));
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
        return createKafkaMessage(s3ObjectId, message, config, null);
    }

    /**
     * Creates the MPF Kafka Message object given an MPF Payload object
     *
     * @param s3ObjectId        S3 object ID for the message
     * @param message           Message to be published to Kafka
     * @param config            kafka configuration. used for getting topic name. deadLetterQueueName used for error
     * @param targetApplication app to target message at
     * @return list of kafka wrapper object containing topic names and kafka json messages and message type.
     *      message type will be used to check for an error message.
     */
    public Single<KafkaOutboundMessageWrapper> createKafkaMessage(String s3ObjectId, MPFPayloadBase message,
                                                                  MPFKafkaConfig config, String targetApplication) {
        return Single.fromCallable(() -> {
            Message outgoingMessage = (Message) message;
            outgoingMessage.setS3MessageFile(outgoingMessage.getMessageProcessingId());
            outgoingMessage.setS3MessageKey(s3ObjectId);

            int kafkaStoragePayloadSize = getKafkaStoragePayloadSize();
            boolean isMessageForDLQ = isErrorMessageForDLQ(outgoingMessage);
            int messageSize = Json.encode(message).map(String::length)
                    .orElse((int) outgoingMessage.getTotalMessageSize());
            messageLogger.debug(() -> "Message file size: " + messageSize + " Total Message Size: "
                    + outgoingMessage.getTotalMessageSize());
            if (!isDlqManagerSupported(tlContext) && isMessageForDLQ) {
                messageLogger.debug(() -> "Message is being sent to DLQ. Storing message "
                        + "payload only in kafka. Message processing Id [" + outgoingMessage.getS3MessageFile() + "]");
                outgoingMessage.setStack(null);
                outgoingMessage.setRetrialConfiguration(null);
                outgoingMessage.setS3Details(null);
                outgoingMessage.setS3MessageFile(null);
                outgoingMessage.getContext().getHeaders().setStack(null);
                outgoingMessage.getContext().getHeaders().getContext().setAuthzToken(null);
                outgoingMessage.setMessageReplayTimes(null);
                outgoingMessage.setMessageState(null);
                outgoingMessage.setContextVariables(null);
            } else if (messageSize < kafkaStoragePayloadSize) {
                messageLogger.debug("Message size < {}. Storing message payload in kafka. "
                        + "Object Id [{}]", kafkaStoragePayloadSize, s3ObjectId);
            } else {
                outgoingMessage.setPayload(null);
                outgoingMessage.setS3Details(null);
                outgoingMessage.setStack(null);
                outgoingMessage.getContext().getHeaders().setStack(trimStack(messageLogger,
                        outgoingMessage.getContext().getHeaders().getStack()));
                outgoingMessage.getContext().getHeaders().getContext().setAuthzToken(null);
                messageLogger.debug("Message size >= {}. Storing message payload only in S3. "
                        + "Object Id [{}]", kafkaStoragePayloadSize, s3ObjectId);
            }
            return Pair.of(outgoingMessage, isMessageForDLQ);
        }).flatMap(outgoingMessageAndIsForDLQ -> getTopicName(config, outgoingMessageAndIsForDLQ.getLeft(),
                outgoingMessageAndIsForDLQ.getRight())
                .flatMap(topic -> MPFPartitionGroupInfoRetriever.getInstance().getConfigForMessageTopic(topic)
                        .map(pgMap -> {
                            validateAndSetPartitionGroupName(outgoingMessageAndIsForDLQ.getLeft(), pgMap, topic);
                            return topic;
                        }))
                .map(topic -> getKafkaOutboundMessageWrapper(outgoingMessageAndIsForDLQ.getLeft(), topic,
                        targetApplication)));
    }

    /**
     * Get kafkaStoragePayloadSize from app config with max of 1 MB.
     *
     * @return kafkaStoragePayloadSize in bytes, 1 MB max.
     */
    private int getKafkaStoragePayloadSize() {
        int kafkaStoragePayloadSize = MapUtils.getInteger(moduleContext.getConfigMap(), "kafkaStoragePayloadSize",
                MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT);
        if (kafkaStoragePayloadSize > MAX_PAYLOAD_SIZE_KAFKA_STORAGE_LIMIT) {
            messageLogger.warn("Configured kafkaStoragePayloadSize of {} bytes is greater than the 1MB limit "
                    + "in Kafka. Will use 1MB as the size", kafkaStoragePayloadSize);
            kafkaStoragePayloadSize = MAX_PAYLOAD_SIZE_KAFKA_STORAGE_LIMIT;
        }
        return kafkaStoragePayloadSize;
    }

    /**
     * Check if user provides PartitionGroupConfiguration with a partitionGroupName and
     * failOnInvalidPartitionGroup is set to true that the partitionGroupName is valid for the topic. Throw
     * IllegalArgumentException if it is not.
     * Set the setPublishedToPartitionGroup value on the message.
     *
     * @param message           Message with partitionGroupConfiguration
     * @param partitionGroups   Map of partitionGroups for the topic
     * @param topic             Topic message will be published to
     */
    private void validateAndSetPartitionGroupName(Message message, Map<String, PartitionGroup> partitionGroups,
                                                  String topic) {
        if (Objects.nonNull(message.getPartitionGroupConfiguration())
                && Objects.nonNull(message.getPartitionGroupConfiguration().getPartitionGroupName())) {
            Optional<PartitionGroup> existingPartitionGroup = Optional
                    .ofNullable(partitionGroups.get(message.getPartitionGroupConfiguration().getPartitionGroupName()));
            // Sender specified PG on message
            if (existingPartitionGroup.isEmpty()) {
                // Sender specified group, but it is invalid
                invalidPartitionGroupsCounter.increment();
                if (message.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup()) {
                    throw new IllegalArgumentException(String.format("PartitionGroup %s is invalid for topic %s",
                            message.getPartitionGroupConfiguration().getPartitionGroupName(), topic));
                } else {
                    // Sender specified invalid group, use default
                    messageLogger.warn("PartitionGroup {} is invalid for topic {}. The {} will be used instead",
                            message.getPartitionGroupConfiguration().getPartitionGroupName(),
                            topic,
                            DEFAULT_PARTITION_GROUP);
                    message.setPublishedToPartitionGroup(DEFAULT_PARTITION_GROUP);
                    message.getPartitionGroupConfiguration().setPartitionGroupName(DEFAULT_PARTITION_GROUP);
                }
            }  else {
                // sender specified valid group, use provided group
                message.setPublishedToPartitionGroup(existingPartitionGroup.get().getName());
            }
        } else {
            // Sender did not specify group, use default
            message.setPublishedToPartitionGroup(DEFAULT_PARTITION_GROUP);
            if (Objects.isNull(message.getPartitionGroupConfiguration())) {
                message.setPartitionGroupConfiguration(new PartitionGroupConfiguration());
            }
            message.getPartitionGroupConfiguration().setPartitionGroupName(DEFAULT_PARTITION_GROUP);
        }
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
                        .getConfigForAppMessageInfo(ENV_MANAGER_APP_NAME)
                        .map(ActionFetchAppMessageInfoAppMessageInfoTypeDef::getDeadLetterQueue)
                        .switchIfEmpty(Single.defer(() -> {
                            messageLogger.warn("Unable to find app message info for environment manager");
                            return Single.error(new KeyNotFoundException(APP_MESSAGE_INFO_TABLE, ENV_MANAGER_APP_NAME));
                        }))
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
                moduleContext.getApplicationName()) || (incomingMessage != null
                && MPFErrorHandlingUtil.isErrorMessageType(getMessageType(), moduleContext.getApplicationName()));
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
     * @param outgoingMessage   Outgoing message
     * @param topic             topic name
     * @param targetApplication Target application
     * @return new kafka outbound message wrapper
     */
    private KafkaOutboundMessageWrapper getKafkaOutboundMessageWrapper(Message outgoingMessage,
                                                                       String topic, String targetApplication) {
        return KafkaOutboundMessageWrapper.builder()
                .withTopicName(topic)
                .withKafkaMessageJson(Json.encode(outgoingMessage).orElseThrow(IllegalStateException::new))
                .withMessageType(outgoingMessage.getMessageType())
                .withPauseDuration(outgoingMessage.getMessageDelay())
                .withPartitionGroupConfiguration(outgoingMessage.getPartitionGroupConfiguration())
                .withCallingAppName(outgoingMessage.getContext().getHeaders().getContext().getAppName())
                .withTotalMessageSize(outgoingMessage.getTotalMessageSize())
                .withMessageSizeBucket(MetricUtils
                        .getMessageSizeBucket(outgoingMessage.getTotalMessageSize(), moduleContext, messageLogger))
                .withTargetApplication(targetApplication)
                .withMpfS3TagFile(outgoingMessage.getMpfS3TagFile())
                .withS3MessageKey(outgoingMessage.getS3MessageKey())
                .build();
    }

    /**
     * Retrieves the payload and stores the value no this adapter.
     * Retrieves the payload from the input kafka message, if it exists, or from s3.
     *
     * @return Completable
     */
    @Override
    public Completable retrievePayload() {
        return Single.fromCallable(() -> (incomingMessage.getPayload() != null
                        && incomingMessage.getS3Details() != null)
                        || StringUtils.isBlank(incomingMessage.getS3MessageFile()))
        .flatMapCompletable(kafkaMessageContainsPayload -> kafkaMessageContainsPayload
                ? Completable.complete()
                : retrievePayloadS3())
                .andThen(Completable.defer(() -> Completable.fromAction(this::setConsumedTime)));
    }

    /**
     * Retrieves the payload from s3.
     *
     * @return Completable
     */
    private Completable retrievePayloadS3() {
        String messageKey = MessageKeyUtils.determineS3MessageKey(incomingMessage);
        messageLogger.info("Retrieving message from s3 with object id: "
                + messageKey);

        return mpfS3Helper.getAndDecodeS3File(messageKey, incomingMessage.getS3VersionId(), messageLogger)
                        .flatMapCompletable(decodedValue -> {
                            incomingMessage = decodedValue.withS3MessageFile(incomingMessage.getS3MessageFile())
                                    .withS3VersionId(incomingMessage.getS3VersionId())
                                    .withConsumedFromTopic(incomingMessage.getConsumedFromTopic())
                                    .withConsumedFromPartition(incomingMessage.getConsumedFromPartition())
                                    .withPublishedToPartitionGroup(incomingMessage.getPublishedToPartitionGroup());
                            return Completable.complete();
                        });
    }

    /**
     * Captures the kafka throttle metric. How long it took to process the kafka message.
     * Processing end time - processing start time.
     */
    @Override
    public void captureKafkaThrottleMetric() {
        kafkaMetricThrottle.record(getTimeNow() - incomingMessage.getMessagePublishedTime());
    }

    @Override
    public Single<Boolean> shouldMessageBeSkipped() {
        return shouldMessageBeSkipped(false);
    }

    @Override
    public Single<Boolean> shouldMessageBeSkipped(boolean skipMessageStateCheck) {
        if (skipMessage) {
            return Single.just(skipMessage);
        }
        boolean isMessageFromDLQ = StringUtils.isBlank(incomingMessage.getS3MessageFile());
        if (isMessageFromDLQ) {
            setSkipMessage(true);
            messageLogger.warn("No s3 message file found for message with id {}, skipping message.",
                    incomingMessage.getMessageProcessingId());
            return Single.just(skipMessage);
        } else if (shouldSkipErrorResponse()) {
            setSkipMessage(true);
            messageLogger.warn("Error Response with message service {} is not meant for this app {}, "
                    + "skipping message.", incomingMessage.getMessageService(), moduleContext.getApplicationName());
            return Single.just(skipMessage);
        }

        return shouldSkipMessageOnDuplicateOrThrowErrOnPoison(skipMessageStateCheck);
    }

    /**
     * Check if the incomingMessage is a duplicate or poisonous by reading REDIS state of incomingMessage
     *
     * @return whether the incomingMessage should be skipped because it is a duplicate or poisonous
     */
    private Single<Boolean> shouldSkipMessageOnDuplicateOrThrowErrOnPoison(boolean checkForPoisonMessageOnly) {
        if (!MPFConfigRetriever.getInstance().useMessageState()) {
            return Single.just(skipMessage);
        }

        return Maybe.defer(() -> getMessageStateFromMemcached(determineMessageProcessingIdToUpdate()))
                    .map(messageState -> {
                        String messageProcessingIdToCheck = determineMessageProcessingIdToUpdate();
                        if (messageState.contains(MPFMessageState.POISON.toString())) {
                            messageLogger.info("Message with id {} has POISON message state, "
                                    + "throwing a non-retryable exception.", messageProcessingIdToCheck);
                            throw new MPFPoisonMessageException(String.format(
                                    "POISON message state detected for message with id: %s",
                                    messageProcessingIdToCheck));
                        }
                        if (checkForPoisonMessageOnly) {
                            return skipMessage;
                        }
                        if (messageState.equals(MPFMessageState.COMPLETED.toString())) {
                            messageLogger.info("Message with id {} has COMPLETED message state, skipping message.",
                                    messageProcessingIdToCheck);
                            setSkipMessage(true);
                        } else if (messageState.contains(MPFMessageState.AWAITING_RESPONSE.toString())) {
                            String callerMessageService = determineCallerMessageService();
                            if (shouldSkipAwaitingResponse(messageState, callerMessageService,
                                    messageProcessingIdToCheck)) {
                                messageLogger.info("Message with id {} has {} message state, while incoming"
                                                + " message has id {}, class {}, message service {},"
                                                + " and messageProcessingStartedTime {},"
                                                + " skipping message.",
                                        messageProcessingIdToCheck, messageState,
                                        incomingMessage.getMessageProcessingId(),
                                        incomingMessage.getMessageClass(),
                                        callerMessageService,
                                        incomingMessage.getMessageProcessingStartedTime());
                                setSkipMessage(true);
                            }
                        }
                        return skipMessage;
                    }).toSingle(skipMessage);
    }

    /**
     * Check if the message is error response and is intended for this app to process.
     *
     * @return true if message is error response and intended for this app to process, false otherwise.
     */
    private boolean shouldSkipErrorResponse() {
        return incomingMessage.getMessageClass().equals(MPFMessageClass.ERROR_RESPONSE)
                && !moduleContext.getApplicationName().equalsIgnoreCase(getAppNameFromService());
    }

    /**
     * For awaiting response message state, check that incoming message is a response and has the expected message id.
     * If target message service in the message state is not equal to the message service of the caller, skip message.
     * If the message state is of an older style value (AWAITING_RESPONSE:app:messageId:startedTime), don't skip.
     * If message service of caller could not be determined, don't skip
     *
     * @param messageState          Awaiting response message state of AWAITING_RESPONSE:app:messageService:startedTime
     * @param messageServiceToCheck         Message Service of child
     * @param messageProcessingIdToCheck    Message Processing ID of child
     * @return True if message should be skipped based on message state. False if message shouldn't be skipped.
     */
    private boolean shouldSkipAwaitingResponse(String messageState, String messageServiceToCheck,
                                               String messageProcessingIdToCheck) {
        boolean isResponse = RequestMessageUtils.isResponseOrErrorMessageClass(
                incomingMessage.getMessageClass());
        String[] messageStateParts = messageState.split(COLON_DELIMITER);
        if (!isResponse) {
            return true;
        } else if (StringUtils.isBlank(messageServiceToCheck)) {
            return false;
        } else if (messageStateParts.length < 4) {
            messageLogger.debug(() -> "Message state " + messageState
                    + " of message with id " + messageProcessingIdToCheck
                    + " does not contain a messageProcessingStartedTime, "
                    + "will not skip incoming message with id " + incomingMessage.getMessageProcessingId()
                    + " in case the message state is stale.");
            return false;
        }

        String messageService = String.join(COLON_DELIMITER, messageStateParts[1], messageStateParts[2]);
        if (containsUUID(messageService)) {
            messageLogger.debug(() -> "Message state " + messageState
                    + " of message with id " + messageProcessingIdToCheck
                    + " does not contain a target message service, it contains a messageProcessingId"
                    + " as per old message state value syntax,"
                    + " will not skip incoming message with id " + incomingMessage.getMessageProcessingId()
                    + " in case the message state is stale.");
            return false;
        }

        long messageProcessingStartedTime;
        try {
            messageProcessingStartedTime = Long.parseLong(messageStateParts[3]);
        } catch (NumberFormatException err) {
            messageLogger.warn("Invalid format found for messageProcessingStartedTime " + messageStateParts[3]
                    + " from message state " + messageState + " of message with id " + messageProcessingIdToCheck
                    + ", will not skip incoming message with id "
                    + incomingMessage.getMessageProcessingId() + ".", err);
            return false;
        }
        if (messageProcessingStartedTime < incomingMessage.getMessageProcessingStartedTime()) {
            messageLogger.debug(() -> "messageProcessingStartedTime " + messageProcessingStartedTime
                    + " from message state " + messageState + " of message with id " + messageProcessingIdToCheck
                    + " is older than the messageProcessingStartedTime "
                    + incomingMessage.getMessageProcessingStartedTime() + " of the incoming message indicating the "
                    + "message state is stale, will not skip incoming message with id "
                    + incomingMessage.getMessageProcessingId() + ".");
            return false;
        }

        return !messageService.equals(messageServiceToCheck);
    }

    @Override
    public String getAppNameFromService() {
        return incomingMessage.getMessageService().split(":")[0];
    }

    @Override
    public void setSkipMessage(boolean skipMessage) {
        this.skipMessage = skipMessage;
    }

    @Override
    public void setInconclusiveTransactionConfig(boolean shouldBeSet) {
        this.inconclusiveTransactionConfiguration = shouldBeSet;
    }

    @Override
    public boolean isInconclusiveTransactionConfig() {
        return this.inconclusiveTransactionConfiguration;
    }

    @Override
    public String getMessageProcessingId() {
        return incomingMessage.getMessageProcessingId();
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
        return MessageKeyUtils.determineS3MessageKey(incomingMessage);
    }

    private void setConsumedTime() {
        if (Objects.isNull(incomingMessage.getS3Details())) {
            incomingMessage.setS3Details(new MessageS3Detail().withSubscribingApps(new ArrayList<>()));
        }
        incomingMessage.getS3Details().getSubscribingApps()
                .add(new MessageSubscribingAppEntry()
                        .withAppName(moduleContext.getApplicationName())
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
    public Single<MPFPayloadBase> updateAndReturnMessageForError(Throwable error, MPFKafkaConfig config) {
        this.setErrorMessageState();

        Completable uploadStep = doesMessageFileExistInS3(incomingMessage)
                ? Completable.complete()
                : mpfS3Helper.saveMPFMessageToS3(incomingMessage,
                        MessageKeyUtils.determineS3MessageKey(incomingMessage))
                .ignoreElement();

        return uploadStep.andThen(
                Single.defer(() -> isDlqManagerSupported(tlContext)
                        ? createDlqMessage(config, incomingMessage, error)
                        : createLegacyDlqMessage(incomingMessage, error)));
    }

    /**
     * Construct and return the DLQ message
     *
     * @param config Kafka configuration
     * @param incomingMessage Message body
     * @param error The error that occurred
     *
     * @return DLQ Message
     */
    private Single<Message> createDlqMessage(MPFKafkaConfig config, Message incomingMessage, Throwable error) {
        return getTopicName(config, incomingMessage, true)
            .flatMap(dlqTopicName ->
                MPFErrorHandlingUtil.createMpfErrorMessageForDLQ(
                    messageLogger,
                    incomingMessage,
                    error,
                    mpfS3Helper,
                    this.moduleContext,
                    dlqTopicName))
            .map(message -> {
                incomingMessage.setMessageType(MPFErrorHandlingUtil
                        .getErrorMessageTypeFQN(moduleContext.getApplicationName()));
                defaultAuthZTokenIfNeeded(message);
                return message;
            });
    }

    /**
     * Construct and return the Legacy DLQ message
     *
     * @param incomingMessage Message body
     * @param error The error that occurred
     *
     * @return DLQ Message
     */
    private Single<Message> createLegacyDlqMessage(Message incomingMessage, Throwable error) {
        return MPFErrorHandlingUtil.createMpfErrorMessageForDLQLegacy(messageLogger, incomingMessage, error,
                        mpfS3Helper, this.moduleContext)
                .map(message -> {
                    incomingMessage.setMessageType(MPFErrorHandlingUtil
                            .getErrorMessageTypeFQN(moduleContext.getApplicationName()));
                    return message;
                });
    }

    /**
     * Return true if Dlq Manager is set to receive messages. False if dlq topic will only be used.
     *
     * @param tlContext the context used to consult the feature toggle client.  If null or not instanceof DnpContext
     *                  or DnpContextRx, then false will be returned without calling the FT client.
     * @return true if dlq manager support is active, false otherwise
     */
    protected boolean isDlqManagerSupported(TLContext tlContext) {
        if (tlContext instanceof DnpContext) {
            return FeatureToggleClient.check(TL_44514_MPFDLQ_MANAGER_SUPPORT, DEFAULT_MPFDLQ_MANAGER_SUPPORT,
                    (DnpContext) tlContext);
        } else if (tlContext instanceof DnpContextRx) {
            return FeatureToggleClient.check(TL_44514_MPFDLQ_MANAGER_SUPPORT, DEFAULT_MPFDLQ_MANAGER_SUPPORT,
                    (DnpContextRx) tlContext);
        } else if (tlContext instanceof DnpContextJs) {
            return FeatureToggleClient.check(TL_44514_MPFDLQ_MANAGER_SUPPORT, DEFAULT_MPFDLQ_MANAGER_SUPPORT,
                    ((DnpContextJs) tlContext).contextRx());
        }

        return DEFAULT_MPFDLQ_MANAGER_SUPPORT;
    }

    /**
     * Default authZ token for messages that weren't retrieved from S3 and are being sent to DLQ
     *
     * @param message Message being sent to DLQ
     */
    private void defaultAuthZTokenIfNeeded(Message message) {
        Optional<HeaderContextV2> contextOptional = Optional.ofNullable(message.getContext())
                .map(MessageContext::getHeaders).map(HeadersInternalRequestHeaderV2::getContext);
        if (contextOptional.isPresent() && contextOptional.map(HeaderContextV2::getAuthzToken).isEmpty()) {
            contextOptional.get().setAuthzToken(DEFAULT_AUTHZ_TOKEN);
        }
    }

    @Override
    public String getContextualOwner() {
        return incomingMessage.getContext().getHeaders().getContextualOwner();
    }

    @Override
    public String getDefaultMessageHandlerOwner() {
        String applicationOwner = getContextualOwner();
        if (CollectionUtils.isNotEmpty(incomingMessage.getStack())) {
            applicationOwner = incomingMessage.getStack().get(incomingMessage.getStack().size() - 1)
                    .getApplicationOwnerId(applicationOwner);
        }
        return applicationOwner;
    }

    @Override
    public boolean hasTransactionObjectId() {
        return StringUtils.isNotEmpty(incomingMessage.getTransactionObjectId());
    }

    @Override
    public boolean hasCompletedTransactionWorkflow() {
        return StringUtils.equals(MPF_TRANSACTION_WORKFLOW_DONE_RESPONSE_TYPE, incomingMessage.getMessageType());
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
        return Single.fromCallable(Timer::start)
                .flatMap(sample ->
                        processor.processMessage(new MPFIntermediateMessageV2((Message) payload, contextReqs)
                                        .withConsumerClientId(consumerClientId)
                                        .withConsumerBatchId(consumerBatchId)
                                        .withMessageStateHolder(this.messageStateToUpdate), mpfS3Helper)
                                .doOnSuccess(ign -> sample.stop(processor.getProcessMessageTimer((Message) payload,
                                        PROCESS_MESSAGE_SUCCESS_TIMER)))
                                .doOnError(err -> sample.stop(processor.getProcessMessageTimer((Message) payload,
                                        PROCESS_MESSAGE_ERROR_TIMER))));
    }

    @Override
    public ModuleContext getModuleContext() {
        return this.moduleContext;
    }

    @Override
    public MPFS3Helper getMpfS3Helper() {
        return this.mpfS3Helper;
    }

    @Override
    public MPFMessageStateHolder getMessageStateToUpdate() {
        return this.messageStateToUpdate;
    }

    /**
     * determine the processing id of the calling message
     *
     * @return processing id of the caller
     */
    public String determineCallerProcessingId() {
        MessageStackEntry latestStackEntry = getLatestMessageStackEntry(incomingMessage);
        if (Objects.isNull(latestStackEntry)) {
            String parentProcessingId = incomingMessage.getParentProcessingId();
            if (StringUtils.isEmpty(parentProcessingId)) {
                return "unknownCallerId";
            }
            return parentProcessingId;
        }
        return latestStackEntry.getMessageProcessingId();
    }

    /**
     * determine the message service of the calling message
     *
     * @return message service FQN of the caller
     */
    public String determineCallerMessageService() {
        Map<String, Object> callStack = incomingMessage.getContext().getHeaders().getStack();
        if (Objects.isNull(callStack) || callStack.isEmpty()) {
            return null;
        }
        String callStackLatestEntry = (String) callStack.get(String.valueOf(callStack.size() - 1));
        String[] callStackEntryParts = callStackLatestEntry.split("\\|");
        if (callStackEntryParts.length != 5) {
            return null;
        }
        return callStackEntryParts[callStackEntryParts.length - 1];
    }

    /**
     * Determine where to use the incoming message or the caller processing id to set message state
     *
     * @return message processing id of the message to update its state
     */
    String determineMessageProcessingIdToUpdate() {
        return (RequestMessageUtils.isResponseOrErrorMessageClass(this.getMessageClass())
                ? this.determineCallerProcessingId()
                : incomingMessage.getMessageProcessingId());
    }

    @Override
    public void setErrorMessageState() {
        this.messageStateToUpdate.setMessageState(MPFMessageState.ERROR);
    }

    /**
     * Retrieve the message state from memcached
     *
     * @param messageProcessingId message processing id to get message state
     * @return Maybe of string message state
     */
    private Maybe<String> getMessageStateFromMemcached(String messageProcessingId) {
        String key = MESSAGE_STATE_PREFIX + messageProcessingId;
        return getMemcachedClient()
                .flatMapMaybe(client -> client.get(key))
                .onErrorResumeNext(err -> {
                    messageLogger.error("Failed to get message state from Memcached with key '" + key, err);
                    return Maybe.empty();
                });
    }

    @Override
    public Completable setMessageStateInMemcached() {
        if (Objects.isNull(messageStateToUpdate) || Objects.isNull(messageStateToUpdate.getMessageState())
                || incomingMessage.getMessageClass().equals(MPFMessageClass.FACT)
                || !MPFConfigRetriever.getInstance().useMessageState()) {
            return Completable.complete();
        }
        int messageStateExpiryInSec = EnvironmentUtils.getMessageStateCacheExpiryMinutes() * 60;
        messageStateToUpdate.setMessageProcessingIdKey(determineMessageProcessingIdToUpdate());
        return getMemcachedClient()
                .flatMap(client -> client.set(messageStateToUpdate.getMessageStateKeyForMemcached(),
                        messageStateToUpdate.getMessageStateValueForMemcached(), messageStateExpiryInSec))
                .doOnError(err -> messageLogger.error("Failed to update message state in Memcached with key '"
                        + messageStateToUpdate.getMessageStateKeyForMemcached() + "' and value '"
                        + messageStateToUpdate.getMessageStateValueForMemcached() + "'", err))
                .ignoreElement()
                .onErrorComplete();
    }

    private Single<TLMemcachedClient> getMemcachedClient() {
        return TLMemcachedClientRegistry.getProvider().getClient(new TLMemcachedClientConfig()
                .withAppName(moduleContext.getApplicationName())
                .withDataspace(tlContext.headers().event().dataSpace())
                .withEnvironment(EnvironmentUtils.getNamespace()));
    }

    @Override
    public TLContext getContext() {
        return tlContext;
    }
}
