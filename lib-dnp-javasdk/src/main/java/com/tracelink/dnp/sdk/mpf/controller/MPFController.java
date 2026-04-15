/*
 *  Copyright (C) 2025. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.controller;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.adminutils.tracing.LocalOTelContextMap;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoAppMessageInfoTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.MpfSqsConfigurationTypeDefinition;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.MPFBatchMetricRegistry;
import com.tracelink.dnp.sdk.exceptions.MPFMaxWaitCyclesExceededException;
import com.tracelink.dnp.sdk.exceptions.MPFMessageTooLargeException;
import com.tracelink.dnp.sdk.exceptions.MPFPostProcessingException;
import com.tracelink.dnp.sdk.exceptions.MPFWaitCycleException;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.kafka.OffsetTracker;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MessageHolder;
import com.tracelink.dnp.sdk.mpf.repo.TLDeciderHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLErrorHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLTransactionWorkflowHandlersRepo;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.common.header.Header;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIVE_COUNT_HEADER;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.WAIT_CYCLE_HEADER;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.doesConsumerRecordContainHeader;
import static com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient.MPF_SQS_RETRIES_DEFAULT;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.isMPFPoisonMessageException;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.shouldFailImmediately;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MPF_TARGET_APP_HEADER;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.censorSensitiveData;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.endSpan;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.initiateSpan;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.isTransactionWorkflowClass;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CLASS_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CONSUMER_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CONSUMER_PARTITION_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_ERROR_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_FILE_SIZE_SUMMARY;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_OVER_MEMORY_LIMIT_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_NUMBER_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_SKIP_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_SUCCESS_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_TOPIC_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_WAIT_CYCLE_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_WAIT_CYCLE_EXCEEDED_COUNTER;
import static com.tracelink.dnp.sdk.tracing.operation.OperationInformation.SpanOperationType.SEND_MESSAGE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.COLON_DELIMITER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_TRANSACTION_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TRANSACTION_WORKFLOW_MESSAGE_SERVICE;
import static java.util.Objects.nonNull;

/**
 * MPF Controller handles all business logic for processing messages.
 * Created by alyman on 27Oct2021
 */
public class MPFController {
    public static final String EXCEPTION_THROWN_PUBLISHING_MESSAGES = "Retry-able exception thrown "
            + "processing outgoing messages";
    private final PrefixLookupManager prefixLookupManager;
    private final MPFKafkaConfig config;
    private final TLMessagePipelineManager pipelineManager;
    private final TLMessagePipeline pipeline;
    protected final String appName;

    private final DefaultMetricRegistry defaultMetricRegistry;
    private final Map<MPFMessageClass, Counter> successCounters = new HashMap<>();
    private final Map<MPFMessageClass, Counter> errorCounters = new HashMap<>();
    private final Map<MPFMessageClass, Counter> skipCounters = new HashMap<>();
    private Counter messageTooBigForMemoryAllocationCounter;
    private Counter maxWaitCyclesExceededCounter;
    private Counter waitCycleCounter;
    private final Map<String, DistributionSummary> distributionSummaryByTopics = new HashMap<>();
    private boolean allowPrometheusFallback;

    private final MPFBatchMetricRegistry mpfMetricRegistry;
    private final TLOpenTelemetryClientVertxImpl openTelemetryClient;

    /**
     * Private constructor for creating MPF Controller.
     * Should be retrieved using getInstance() after calling init() to initialize.
     *
     * @param pipeline Pipeline for the app
     * @param config   kafka configuration
     */
    public MPFController(TLMessagePipeline pipeline, MPFKafkaConfig config) {
        this.pipelineManager = pipeline.getPipelineManager();
        this.pipeline = pipeline;
        this.mpfMetricRegistry = new MPFBatchMetricRegistry(MPFController.class, pipelineManager.getModuleContext());
        this.appName = pipelineManager.getModuleContext().getApplicationName();
        this.prefixLookupManager = pipelineManager.getContextReqs().getPrefixLookupManager();
        this.config = config;
        this.allowPrometheusFallback = allowPrometheusFallback();

        this.defaultMetricRegistry = DefaultMetricRegistry.instance(pipelineManager.getModuleContext());
        buildControllerMetrics();
        openTelemetryClient = new TLOpenTelemetryClientVertxImpl(pipelineManager.getVertx(),
                pipelineManager.getContextLogger());
    }

    /**
     * Compare the applicationType with the list of approved prometheus fallback applicationTypes to determine if
     * prometheus routing fallback should be allowed.
     *
     * @return True if fallback is allowed, else false
     */
    private boolean allowPrometheusFallback() {
        Set<ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType> allowPrometheusFallbackTypes =
                Set.of(ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.SYSTEM,
                        ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.USER_APPLICATION,
                        ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.OTHER);
        ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType applicationType =
                pipelineManager.getApplicationType();
        if (Objects.isNull(applicationType)) {
            return false;
        }
        return allowPrometheusFallbackTypes.contains(applicationType);
    }

    /**
     * Builds the controller metrics objects.
     */
    private void buildControllerMetrics() {
        for (MPFMessageClass messageClass : MPFMessageClass.values()) {
            successCounters.put(messageClass, defaultMetricRegistry.counter(this.getClass(), MESSAGE_SUCCESS_COUNTER,
                    Pair.of(MESSAGE_CLASS_TAG, messageClass.name())));
            errorCounters.put(messageClass, defaultMetricRegistry.counter(this.getClass(), MESSAGE_ERROR_COUNTER,
                    Pair.of(MESSAGE_CLASS_TAG, messageClass.name())));
            skipCounters.put(messageClass, defaultMetricRegistry.counter(this.getClass(), MESSAGE_SKIP_COUNTER,
                    Pair.of(MESSAGE_CLASS_TAG, messageClass.name())));
        }
        double maxMemory = MPFMessagePipelineManagerRegistry.getInstance().getMaxConfiguredMemory();
        for (String kafkaTopic : config.getTopicsToPoll()) {
            distributionSummaryByTopics.put(kafkaTopic,
                    defaultMetricRegistry.summary(MPFKafkaConsumer.class.getName(), MESSAGE_FILE_SIZE_SUMMARY,
                            maxMemory, true, List.of(Pair.of(MESSAGE_TOPIC_NAME_TAG, kafkaTopic))));
        }
        messageTooBigForMemoryAllocationCounter = defaultMetricRegistry.counter(MPFKafkaConsumer.class,
                MESSAGE_OVER_MEMORY_LIMIT_COUNTER);
        maxWaitCyclesExceededCounter = defaultMetricRegistry.counter(MPFKafkaConsumer.class,
                MESSAGE_WAIT_CYCLE_EXCEEDED_COUNTER);
        waitCycleCounter = defaultMetricRegistry.counter(MPFKafkaConsumer.class, MESSAGE_WAIT_CYCLE_COUNTER);
    }

    private TLMessageHandlerRegistry getMessageHandlerRegistry() {
        return pipelineManager.getMessageHandlerRegistry();
    }

    /**
     * Decode the String recordValue from kafka and create the MessageAdapter.
     * Does not retrieve the payload if stored in S3
     *
     * @param consumerRecord The consumer record pulled from kafka
     * @param consumerClientId  Consumer client id for logging
     * @param consumerBatchId   Consumer batch id for logging
     * @return Single of MessageAdapter
     */
    protected Single<MessageAdapter> decodeMessageAndCreateAdapter(KafkaConsumerRecord<String, String> consumerRecord,
                                                                 String consumerClientId, String consumerBatchId) {
        return Completable.fromAction(() -> pipelineManager.getContextLogger().debug(() -> "Decoding input record: "
                        + censorSensitiveData(consumerRecord.value())))
                .andThen(Single.defer(() -> Json.IMPL.decodeValueRelaxed(consumerRecord.value(), Message.class)
                        .toMaybe()
                        .map(decodedMessage -> {
                            incrementConsumerPartitionCounter(consumerRecord, decodedMessage);
                            return decodedMessage.withConsumedFromPartition(consumerRecord.partition())
                                    .withConsumedFromTopic(consumerRecord.topic());
                        })
                        .flatMapSingle(decodedMessage -> MessageAdapterV2Impl.createAdapter(decodedMessage,
                                pipelineManager, consumerClientId, consumerBatchId,
                                config.getMaxMessageProcessingTimeInMins()))))
                .doOnSuccess(adapter -> setSkipMessageIfNotTargetApp(consumerRecord, adapter))
                .doOnError(err -> pipelineManager.getContextLogger().error("Error creating MessageAdapter. "
                        + "No version found for kafka message while decoding: "
                        + censorSensitiveData(consumerRecord.value()) + ". Error: ", err));
    }

    /**
     * Look for target app header on the kafka record. If it is present and does not match the current app, set
     * skipMessage to true.
     *
     * @param consumerRecord    Kafka record to check
     * @param adapter           Message Adapter
     */
    private void setSkipMessageIfNotTargetApp(KafkaConsumerRecord<String, String> consumerRecord,
                                              MessageAdapter adapter) {
        Header targetAppHeader = consumerRecord.getDelegate().record().headers()
                .lastHeader(MPF_TARGET_APP_HEADER);
        if (nonNull(targetAppHeader)) {
            String targetApp = new String(targetAppHeader.value());
            String currentApp = pipelineManager.getModuleContext().getApplicationName();
            if (!currentApp.equals(targetApp)) {
                adapter.getMessageLogger().info("Target application on record {} does not match current "
                        + "application {}. This message will be skipped. Message key: {}", targetApp, currentApp,
                        ((Message) adapter.getMessage()).getS3MessageKey());
                adapter.setSkipMessage(true);
            }
        }
    }

    /**
     * Increments the consumer counter metric for the given topic, partitionGroupName, and partition number.
     * Each record is only counted the first time we try to process and not on any wait cycles.
     *
     * @param consumerRecord    Kafka Consumer Record
     * @param message           Decoded Message
     */
    private void incrementConsumerPartitionCounter(KafkaConsumerRecord<String, String> consumerRecord,
                                                   Message message) {
        if (!doesConsumerRecordContainHeader(consumerRecord, WAIT_CYCLE_HEADER)) {
            String publishedToPartitionGroup = nonNull(message.getPublishedToPartitionGroup())
                    ? message.getPublishedToPartitionGroup()
                    : "null";
            defaultMetricRegistry.counter(MPFKafkaConsumer.class, MESSAGE_CONSUMER_PARTITION_COUNTER, List.of(
                            Pair.of(MESSAGE_CONSUMER_GROUP_NAME_TAG, config.getConsumerGroupName()),
                            Pair.of(MESSAGE_TOPIC_NAME_TAG, consumerRecord.topic()),
                            Pair.of(MESSAGE_PARTITION_GROUP_NAME_TAG, publishedToPartitionGroup),
                            Pair.of(MESSAGE_PARTITION_NUMBER_TAG, String.valueOf(consumerRecord.partition()))))
                    .increment();
        }
    }

    /**
     * Process the consumer record. Creates the adapter and then calls the processing logic. Removes the message from
     * the memory map after processing.
     *
     * @param messageHolder     The message holder
     * @param consumerClientId  Consumer client ID
     * @param consumerBatchId   Consumer Batch ID
     * @return  Completable
     */
    public Completable processConsumerRecord(MessageHolder messageHolder,
                                             String consumerClientId, String consumerBatchId) {
        return decodeMessageAndCreateAdapter(messageHolder.getConsumerRecord(), consumerClientId, consumerBatchId)
                .map(messageHolder::withMessageAdapter)
                .flatMapCompletable(holder ->
                        processConsumerRecord(messageHolder)
                                .doOnEvent(err -> onFinishProcessing(messageHolder, err))
                                .doOnDispose(() -> onFinishProcessing(messageHolder, null)));
    }

    /**
     * Processes the consumer record without batchProcessing.
     * Decodes the input kafka message to determine the version of the incoming request,
     * captures metrics, skips the message if it needs to be skipped, sends the message
     * to all relevant processors, uploads the message to s3, creates the kafka message
     * to be saved in kafka. Either the Kafka Producer or Kafka Consumer will commit the message.
     *
     * @param messageHolder The message Holder
     * @return Completable
     */
    private Completable processConsumerRecord(MessageHolder messageHolder) {
        MessageAdapter messageAdapter = messageHolder.getMessageAdapter();
        KafkaConsumerRecord<String, String> consumerRecord = messageHolder.getConsumerRecord();
        return Completable.fromAction(() -> {
            messageAdapter.getMessageLogger().debug(() -> "Kafka message is from topic "
                    + consumerRecord.topic() + " and partition " + consumerRecord.partition() + " and is "
                    + censorSensitiveData(consumerRecord.value()));
            messageAdapter.captureKafkaThrottleMetric();
        })
        .observeOn(Schedulers.io())
        .andThen(isTransactionWorkflowClass(messageAdapter.getMessageClass())
                ? MPFConfigRetriever.getInstance().getConfigForTransactionWorkflowMessageServices(appName)
                .onErrorResumeNext(err -> {
                    messageAdapter.setInconclusiveTransactionConfig(true);
                    Timer.Sample sample = Timer.start();
                    return updateAndReturnMessageForError(messageAdapter, consumerRecord, err, sample)
                            .flatMapCompletable(messages -> uploadAndPublishMessages(
                                    messageHolder, messages, consumerRecord, true, sample))
                            .andThen(Single.defer(() -> Single.just("")));
                })
                : Single.just(""))
                .flatMapCompletable(messageServices -> Completable.fromAction(() ->
                        checkIfNeedToBeSkipped(messageAdapter, messageServices)))
                .andThen(Completable.defer(() -> checkIfNeedToThrottle(consumerRecord, messageHolder)))
        .andThen(Single.defer(() -> shouldMessageBeSkipped(messageAdapter))
                .flatMapCompletable(shouldBeSkipped -> {
                    if (shouldBeSkipped && !messageAdapter.isInconclusiveTransactionConfig()) {
                        // skip the record
                        Optional.ofNullable(skipCounters.get(messageAdapter.getMessageClass()))
                                .ifPresent(Counter::increment);
                        messageAdapter.getMessageLogger().debug(() -> "Message being skipped with object id: "
                                + messageAdapter.getS3ObjectId());

                        return Completable.fromAction(() ->
                                messageAdapter.getMessageLogger().info("Skipping message. Successfully committed"
                                                + " message to kafka with s3 object id: {}",
                                        messageAdapter.getS3ObjectId()));
                    } else if (messageAdapter.isInconclusiveTransactionConfig()) {
                        return setMessageStateInMemcached(messageHolder)
                                .doOnComplete(() -> messageAdapter.getMessageLogger()
                                        .info("Successfully processed message with s3 object id: {}",
                                                messageAdapter.getS3ObjectId()));
                    } else {
                        return messageAdapter.retrievePayload()
                                .andThen(Completable.defer(() -> processRecord(messageHolder, null)
                                        .andThen(Completable.defer(() -> setMessageStateInMemcached(messageHolder)))
                                        .doOnComplete(() ->  messageAdapter.getMessageLogger().info("Successfully "
                                                        + "processed message with s3 object id: {}",
                                                messageAdapter.getS3ObjectId()))
                                        .onErrorResumeNext(err -> {
                                            messageAdapter.getMessageLogger().error("Failed to process message."
                                                            + " Something went wrong, sending message to SQS to retry.",
                                                    err);
                                            return Completable.error(err);
                                        })));
                    }
                }))
        .onErrorResumeNext(err -> {
            if (err instanceof MPFWaitCycleException) {
                // bubble up error to retry with wait cycles
                return Completable.error(err);
            } else if (isMPFPoisonMessageException(err)) {
                return handleMPFPoisonMessageException(messageHolder, consumerRecord, err);
            }
            messageAdapter.setErrorMessageState();
            messageAdapter.getMessageLogger().error("Error occurred while processing message with key "
                    + messageAdapter.getS3ObjectId() + ". Sending message to SQS to retry.", err);
            return messageAdapter.setMessageStateInMemcached()
                    .andThen(Completable.defer(() -> Completable.error(err)));
        })
        .observeOn(Schedulers.io());
    }

    /**
     * Call adapter to determine if the message should be skipped.
     *
     * @param adapter   Message Adapter
     * @return Single of boolean, true to skip, else false
     */
    public Single<Boolean> shouldMessageBeSkipped(MessageAdapter adapter) {
        return adapter.shouldMessageBeSkipped();
    }

    /**
     * Decodes the adapter and then processes the record with batch processing.
     *
     * @param messageHolder     The message holder
     * @param offsetTracker     Offset tracker for which messages eligible for commit
     * @param consumerClientId  Consumer client id for logging
     * @param consumerBatchId   Consumer batch id for logging
     * @return Completable
     */
    public Completable processConsumerRecordWithBatchProcessing(MessageHolder messageHolder,
                                                                OffsetTracker offsetTracker,
                                                                String consumerClientId, String consumerBatchId) {
        return decodeMessageAndCreateAdapter(messageHolder.getConsumerRecord(), consumerClientId, consumerBatchId)
                .map(messageHolder::withMessageAdapter)
                .flatMapCompletable(holder ->
                        processConsumerRecordWithBatchProcessing(messageHolder, offsetTracker)
                                .doOnEvent(err -> onFinishProcessing(messageHolder, err))
                                .doOnDispose(() -> onFinishProcessing(messageHolder, null)));
    }

    /**
     * Processes the consumer record with batchProcessing.
     * Decodes the input kafka message to determine the version of the incoming request,
     * captures metrics, skips the message if it needs to be skipped, sends the message
     * to all relevant processors, uploads the message to s3, creates the kafka message
     * to be saved in kafka. Either the Kafka Producer or Kafka Consumer will commit the message.
     *
     * @param messageHolder    The message holder
     * @param offsetTracker track which messages eligible for commit
     * @return Completable
     */
    private Completable processConsumerRecordWithBatchProcessing(MessageHolder messageHolder,
                                                                OffsetTracker offsetTracker) {
        AtomicReference<Timer.Sample> sample = new AtomicReference<>();
        MessageAdapter messageAdapter = messageHolder.getMessageAdapter();
        KafkaConsumerRecord<String, String> consumerRecord = messageHolder.getConsumerRecord();
        return Completable.fromAction(() -> {
            messageAdapter.getMessageLogger().debug(() -> "Kafka message is from topic "
                    + consumerRecord.topic() + " and partition " + consumerRecord.partition() + " and is "
                    + censorSensitiveData(consumerRecord.value()));
            messageAdapter.captureKafkaThrottleMetric();
            updateRecordWithMessageId(messageAdapter, consumerRecord, offsetTracker);

        })
        .observeOn(Schedulers.io())
        .andThen(isTransactionWorkflowClass(messageAdapter.getMessageClass())
                ? MPFConfigRetriever.getInstance().getConfigForTransactionWorkflowMessageServices(appName)
                .onErrorResumeNext(err -> {
                    messageAdapter.setInconclusiveTransactionConfig(true);
                    sample.set(Timer.start());
                    return updateAndReturnMessageForError(messageAdapter, consumerRecord, err, sample.get())
                            .flatMapCompletable(messages -> uploadAndPublishMessages(
                                    messageHolder, messages, consumerRecord, true, sample.get()))
                            .andThen(Single.defer(() -> Single.just("")));
                })
                : Single.just(""))
                .flatMapCompletable(messageServices -> Completable.fromAction(() ->
                        checkIfNeedToBeSkipped(messageAdapter, messageServices)))
                .andThen(Completable.defer(() -> checkIfNeedToThrottle(consumerRecord, messageHolder)))
        .andThen(Single.defer(() -> messageAdapter.shouldMessageBeSkipped(true))
                .flatMapCompletable(shouldBeSkipped -> {
                    if (shouldBeSkipped && !messageAdapter.isInconclusiveTransactionConfig()) {
                        sample.set(Timer.start());
                        // skip the record
                        Optional.ofNullable(skipCounters.get(messageAdapter.getMessageClass()))
                                .ifPresent(Counter::increment);
                        messageAdapter.getMessageLogger().debug(() -> "Message being skipped with object id: "
                                + messageAdapter.getS3ObjectId());
                        return offsetTracker.setHandlers(consumerRecord, Map.of())
                                .flatMapCompletable(procAndPayload -> wrapInMetricsCompletable(offsetTracker
                                                .postMessageProcessing(consumerRecord, true),
                                        "message.post.process"))
                                .doOnComplete(() ->
                                        messageAdapter.getMessageLogger().debug("Skipping message. Successfully "
                                                        + "committed message to kafka with s3 object id: {}",
                                                messageAdapter.getS3ObjectId()));
                    } else if (messageAdapter.isInconclusiveTransactionConfig()) {
                        return Completable.complete()
                                .doOnComplete(() ->
                                        offsetTracker.setMessageAdapterOnMessageTracker(consumerRecord, messageAdapter))
                                .doOnComplete(() -> messageAdapter.getMessageLogger()
                                        .info("Successfully processed and committed message to kafka "
                                                + "with s3 object id: {}", messageAdapter.getS3ObjectId()));
                    } else {
                        sample.set(Timer.start());
                        return messageAdapter.retrievePayload()
                                .andThen(Completable.defer(() -> processRecord(messageHolder, offsetTracker)
                                        .doOnComplete(() ->
                                                offsetTracker.setMessageAdapterOnMessageTracker(consumerRecord,
                                                        messageAdapter))
                                .doOnComplete(() -> messageAdapter.getMessageLogger()
                                        .info("Successfully processed and committed message to kafka "
                                                + "with s3 object id: {}", messageAdapter.getS3ObjectId()))
                                .onErrorResumeNext(err -> {
                                    messageAdapter.getMessageLogger().error("Failed to process message."
                                                    + " Something went wrong, sending message to SQS to retry.", err);
                                    return Completable.error(err);
                                }).andThen(Completable.defer(() -> wrapInMetricsCompletable(offsetTracker
                                        .postMessageProcessing(consumerRecord), "message.post.process")))));
                    }
                }))
        .onErrorResumeNext(err -> {
            if (err instanceof MPFWaitCycleException) {
                return Completable.error(err);
            } else if (isMPFPoisonMessageException(err)) {
                return handleMPFPoisonMessageException(messageHolder, consumerRecord, err);
            }
            messageAdapter.setErrorMessageState();
            offsetTracker.setMessageAdapterOnMessageTracker(consumerRecord, messageAdapter);
            messageAdapter.getMessageLogger().error("Error occurred while processing message with key "
                    + messageAdapter.getS3ObjectId() + ". Sending message to SQS to retry.", err);
            mpfMetricRegistry.getFailureCounter("message.post.process.failure.counter", err)
                    .increment(1);
            long time = sample.get().stop(mpfMetricRegistry.getTimer("message.post.process.failure"));
            mpfMetricRegistry.getFailureTimer("message.post.process", err)
                    .record(time, TimeUnit.NANOSECONDS);
            return Completable.error(err);
        })
        .observeOn(Schedulers.io());
    }

    /**
     * Call the message adapter to set the state in redis.
     *
     * @param messageHolder The Message Holder
     * @return Completable
     */
    protected Completable setMessageStateInMemcached(MessageHolder messageHolder) {
        return messageHolder.getMessageAdapter().setMessageStateInMemcached();
    }

    /**
     * Trim adapter from the message holder for non-batch
     *
     * @param messageHolder Holder to trim
     */
    protected void trimMessageHolder(MessageHolder messageHolder) {
        messageHolder.withMessageAdapter(null);
    }

    /**
     * Checks if the message should be skipped because it is too large to process.
     * If it is skipped and won't be retried with a wait cycle, send an error message to caller or DLQ.
     *
     * @param record        Kafka consumer record for message to check for memory throttling.
     * @param messageHolder MessageHolder with adapter and decoded message for record.
     * @return Error completable if message is to retry with wait cycle or fail to publish DLQ message.
     *         Successful completable otherwise.
     */
    private Completable checkIfNeedToThrottle(KafkaConsumerRecord<String, String> record,
                                              MessageHolder messageHolder) {
        return Completable.fromAction(() -> checkIfSpaceToProcessMessage(record, messageHolder.getMessageAdapter()))
                .onErrorResumeNext(throttlingError -> {
                    if (throttlingError instanceof MPFWaitCycleException) {
                        // Bubble up wait cycle error if max wait cycles is not exceeded.
                        return Completable.error(throttlingError);
                    }
                    MessageAdapter messageAdapter = messageHolder.getMessageAdapter();
                    Timer.Sample sample = Timer.start();
                    messageAdapter.setSkipMessage(true);
                    return updateAndReturnMessageForError(messageAdapter, record, throttlingError, sample)
                            .flatMapCompletable(messages ->
                                    uploadAndPublishMessages(messageHolder, messages, record, true, sample))
                            .andThen(Completable.defer(messageAdapter::setMessageStateInMemcached));
                });
    }

    /**
     * Check if there is enough space to process the message.
     * If there is not enough space, throw error to either trigger wait cycle or send message to DLQ.
     *
     * @param messageAdapter                     messageAdapter for message to check
     * @param record                             Kafka consumer record corresponding to message to check
     * @throws MPFMessageTooLargeException       If the record is larger than the memory allocation
     * @throws MPFWaitCycleException             If the record is larger than the available memory
     *                                              and has not reached max wait cycles
     * @throws MPFMaxWaitCyclesExceededException If the record is larger than the available memory
     *                                              and has reached max wait cycles
     */
    private void checkIfSpaceToProcessMessage(KafkaConsumerRecord<String, String> record,
                                              MessageAdapter messageAdapter)
            throws MPFMessageTooLargeException, MPFWaitCycleException, MPFMaxWaitCyclesExceededException {
        ContextLogger contextLogger = messageAdapter.getMessageLogger();
        Message message = (Message) messageAdapter.getMessage();
        if (isThrottlingOptedOutForRecord(record, contextLogger)) {
            contextLogger.debug(() -> "Message with key: " + message.getS3MessageKey()
                    + " is opted out of memory throttling");
        } else if (MPFMessagePipelineManagerRegistry.getInstance().checkAndUpdateSize(message.getTotalMessageSize(),
                getMemoryMapKey(message), contextLogger, pipelineManager.getTLContext())) {
            contextLogger.debug(() -> "There is enough memory to consume key: " + message.getS3MessageKey());
        } else if (message.getTotalMessageSize() > MPFMessagePipelineManagerRegistry.getInstance()
                .getMaxConfiguredMemory()) {
            messageTooBigForMemoryAllocationCounter.increment();
            String errMsg = String.format("Message with totalMessageSize %s and key %s is too large for current "
                            + "memory allocation %s (%s%%). Message will be sent to the DLQ and committed",
                    message.getTotalMessageSize(),
                    message.getS3MessageKey(),
                    MPFMessagePipelineManagerRegistry.getInstance().getMaxConfiguredMemory(),
                    MPFMessagePipelineManagerRegistry.getInstance().getMessageMemoryConsumptionPercentage());
            contextLogger.error(errMsg);
            throw new MPFMessageTooLargeException(errMsg);
        } else {
            int currentWaitCycle = 0;
            if (MPFKafkaConsumer.doesConsumerRecordContainHeader(record, WAIT_CYCLE_HEADER)) {
                currentWaitCycle = Integer.parseInt(new String(record.getDelegate().record()
                        .headers().lastHeader(WAIT_CYCLE_HEADER).value()));
            }
            currentWaitCycle++;
            int maxWaitCycles = pipeline.getMaxWaitCycles();
            contextLogger.warn("Not enough memory to consume message with key: {}, currently on wait cycle {} "
                            + "of {} cycles", message.getS3MessageKey(), currentWaitCycle, maxWaitCycles);
            if (currentWaitCycle > maxWaitCycles) {
                maxWaitCyclesExceededCounter.increment();
                throw new MPFMaxWaitCyclesExceededException(String.format("Max wait cycle limit: %s "
                        + "reached for message poll. Message will be sent to the DLQ and committed."
                        + " Please consider decreasing your messagePipeline's maxPollRecords or increasing "
                        + "messageMemoryConsumptionPercentage", maxWaitCycles));
            } else {
                record.getDelegate().record().headers().add(WAIT_CYCLE_HEADER,
                        String.valueOf(currentWaitCycle).getBytes());
                waitCycleCounter.increment();
                throw new MPFWaitCycleException(String.format("Not enough memory to consume message with key %s."
                        + "Currently on wait cycle %d of %d, so will retry once the current set of messages "
                        + "finish processing.", message.getS3MessageKey(), currentWaitCycle, maxWaitCycles));
            }
        }
    }

    /**
     * Determine if there are throttling opt-outs for the given record.
     *
     * @param record        Kafka record to check for throttling opt-outs
     * @param contextLogger Logger
     * @return True if the record is opted out of memory throttling. False if it should be considered for throttling.
     */
    private boolean isThrottlingOptedOutForRecord(KafkaConsumerRecord<String, String> record,
                                                  ContextLogger contextLogger) {
        Optional<Set<String>> optOuts = pipeline.getPartitionGroupOptOutsForTopic(record.topic());
        if (optOuts.isPresent()) {
            if (optOuts.get().isEmpty()) {
                contextLogger.debug(() -> "PartitionGroups list is empty for topic " + record.topic()
                        + ". Message will not be considered for throttling");
                return true;
            }
            PartitionGroupConfiguration pgConfig = Json.decodeValue(record.key(),
                    PartitionGroupConfiguration.class).orElse(new PartitionGroupConfiguration());
            String pgName = org.apache.commons.lang3.StringUtils.isNotBlank(pgConfig.getPartitionGroupName())
                    ? pgConfig.getPartitionGroupName()
                    : DEFAULT_PARTITION_GROUP;
            if (optOuts.get().contains(pgName)) {
                contextLogger.debug(() -> "PartitionGroup " + pgName + " is opted out of throttling for topic "
                        + record.topic() + ". Message will not be considered for throttling");
                return true;
            }
            contextLogger.debug(() -> "Topic " + record.topic()
                    + " has throttlingOptOuts, but partitionGroup " + pgName + " is not present in the "
                    + "partitionGroupNames list. Message will be considered for throttling");
        } else {
            contextLogger.debug(() -> "No throttlingOptOuts set for topic " + record.topic()
                    + ". Message will be considered for throttling");
        }
        return false;
    }

    /**
     * Get the key to be used in the memory map for the given message.
     * Format: s3VersionId + - + appName
     *
     * @param message Message to get key for
     * @return String key
     */
    private String getMemoryMapKey(Message message) {
        return String.format("%s-%s", message.getS3VersionId(),
                pipelineManager.getModuleContext().getApplicationName());
    }

    /**
     * When a record finishes processing, remove it from the memory map and record its size if it was processed.
     *
     * @param messageHolder  The message holder
     * @param err            Throwable if message was not processed.
     */
    private void onFinishProcessing(MessageHolder messageHolder,
                                    Throwable err) {
        if (nonNull(messageHolder.getMessageAdapter())) {
            Message message = ((Message) messageHolder.getMessageAdapter().getMessage());
            String memoryMapKey = getMemoryMapKey(message);
            MPFMessagePipelineManagerRegistry registry = MPFMessagePipelineManagerRegistry
                    .getInstance();
            if (Objects.isNull(err)) {
                recordMessageSize(message, memoryMapKey, messageHolder.getConsumerRecord().topic());
            }

            registry.removeMessageFromQueue(memoryMapKey);
            trimMessageHolder(messageHolder);
        }
    }

    /**
     * Records the message size of the record that was processed
     *
     * @param message       message that was processed
     * @param memoryMapKey  s3VersionId + - + appName if the message was throttled
     */
    private void recordMessageSize(Message message, String memoryMapKey, String topic) {
        if (MPFMessagePipelineManagerRegistry.getInstance().hasMessageBeenThrottled(memoryMapKey)) {
            distributionSummaryByTopics.get(topic).record(message.getTotalMessageSize());
        } else {
            distributionSummaryByTopics.get(topic)
                    .record(Json.encode(message)
                            .map(jsonMessage -> Double.valueOf(jsonMessage.length()))
                            .orElse(Double.valueOf(message.getTotalMessageSize())));
        }
    }

    /**
     * Process the incoming kafka consumer message. Sends the message to all relevant processors,
     * uploads the message to s3, creates the kafka message to be saved in kafka. Either the Kafka Producer
     * or Kafka Consumer will commit the message.
     *
     * @param messageHolder The message holder
     * @return Completable
     */
    private Completable processRecord(MessageHolder messageHolder, OffsetTracker offsetTracker) {
        Timer.Sample sample = Timer.start();
        // Clone the input message for processing.
        // If any error happens later, the original message will be put to the configured dead letter queue
        MessageAdapter messageAdapter = messageHolder.getMessageAdapter();
        KafkaConsumerRecord<String, String> consumerRecord = messageHolder.getConsumerRecord();
        return Single.fromCallable(messageAdapter::cloneMessage)
                .flatMap(payload -> getMessageProcessors(payload, messageHolder))
                .flatMap(map -> {
                    if (offsetTracker != null) {
                        return offsetTracker.setHandlers(consumerRecord, map);
                    }
                    return Single.just(map);
                })
                .flatMapObservable(map -> Observable.fromIterable(map.entrySet()))
                .map(processorPair -> Pair.of(processorPair, (Throwable) null))
                .onErrorReturn(err -> Pair.of(null, err))
                .flatMapSingle(processorErrorPair -> {
                    if (nonNull(processorErrorPair.getLeft())) {
                        Map.Entry<TLMessageProcessor, MPFPayloadBase> processorPair = processorErrorPair.getLeft();
                        return messageAdapter.processMessage(processorPair.getValue(), processorPair.getKey())
                                .doOnError(err -> setMessageServiceIfNeeded(messageAdapter, processorPair.getKey()));
                    } else {
                        Throwable errorToUse;
                        if (processorErrorPair.getRight() instanceof KeyNotFoundException) {
                            messageAdapter.getMessageLogger().warn("Detected KeyNotFoundException in pre-processing,"
                                    + " but the message is intended for this app. RetryableException will be used to "
                                    + "facilitate retries", processorErrorPair.getRight());
                            errorToUse = new RetryableException("Retrying due to KeyNotFoundException in "
                                    + "pre-processing", processorErrorPair.getRight());
                        } else {
                            errorToUse = processorErrorPair.getRight();
                        }
                        return handlePreMessageProcessingError(messageAdapter, errorToUse);
                    }
                })
                .map(result -> {
                    Optional.ofNullable(successCounters.get(messageAdapter.getMessageClass()))
                            .ifPresent(Counter::increment);
                    return result;
                })
                .onErrorResumeNext(err -> {
                    return updateAndReturnMessageForError(messageAdapter, consumerRecord, err, sample).toObservable();
                }).flatMapCompletable(messages ->
                        uploadAndPublishMessages(messageHolder, messages, consumerRecord, true, sample));
    }

    /**
     * Increment failure metrics and call adapter to prepare message for the DLQ.
     *
     * @param messageAdapter    Message Adapter
     * @param consumerRecord    Kafka consumer record
     * @param err               Encountered error
     * @param sample            Timer Sample
     * @return Single List of MPFPayloadBase
     */
    private Single<List<MPFPayloadBase>> updateAndReturnMessageForError(MessageAdapter messageAdapter,
                                                                    KafkaConsumerRecord<String, String> consumerRecord,
                                                                    Throwable err, Timer.Sample sample) {
        if (MPFErrorHandlingUtil.isMPFSubmitTimerException(err)
                || MPFErrorHandlingUtil.isMpfPostProcessingException(err)) {
            boolean shouldRetry = shouldRetrySqsRecord(messageAdapter, consumerRecord, err);
            if (shouldRetry) {
                return Single.error(err);
            }
        }
        Optional.ofNullable(errorCounters.get(messageAdapter.getMessageClass()))
                .ifPresent(Counter::increment);
        // If exception happened, mark the message with error message type and return message to send to DLQ
        messageAdapter.getMessageLogger().error("Marking message failed", err);
        mpfMetricRegistry.getFailureCounter("message.process.consumer.record.failure.counter", err)
                .increment(1);
        long time = sample.stop(mpfMetricRegistry.getTimer("message.process.consumer.record.failure"));
        mpfMetricRegistry.getFailureTimer("message.process.consumer.record.failure", err)
                .record(time, TimeUnit.NANOSECONDS);
        if (MPFErrorHandlingUtil.isS3ThrottlingException(err)) {
            return Single.error(err);
        }
        return messageAdapter.updateAndReturnMessageForError(err, config).map(List::of);
    }

    /**
     * Checks whether a message should be sent to SQS for backoff or DLQ when MPFSubmitTimerException or
     * MPFPostProcessingException is thrown
     *
     * @param messageAdapter    Message Adapter
     * @param consumerRecord    Kafka consumer record
     * @param err               Encountered error
     * @return boolean value indicating whether it should be retried
     */
    private boolean shouldRetrySqsRecord(MessageAdapter messageAdapter,
                                         KafkaConsumerRecord<String, String> consumerRecord,
                                         Throwable err) {
        int receiveCount = Optional.ofNullable(consumerRecord.getDelegate().record().headers()
                        .lastHeader(RECEIVE_COUNT_HEADER))
                .map(Header::value)
                .map(String::new)
                .map(Integer::parseInt)
                .orElse(0);

        MpfSqsConfigurationTypeDefinition mpfSqsConfiguration;
        if (pipeline.getConfig().getIsParallelConsumerEnabled()
                && pipeline.getConfig().getParallelConsumer() != null) {
            mpfSqsConfiguration = pipeline.getConfig().getParallelConsumer().getMpfSqsConfiguration();
        } else {
            mpfSqsConfiguration = pipeline.getConfig().getMpfSqsConfiguration();
        }

        int maxRetries = Optional.ofNullable(mpfSqsConfiguration)
                .map(MpfSqsConfigurationTypeDefinition::getMpfSqsRetries)
                .orElse(MPF_SQS_RETRIES_DEFAULT) - 1;

        if (receiveCount < maxRetries) {
            messageAdapter.getMessageLogger().info(
                    String.format(err.getClass().getSimpleName() + " found for message with key: %s, ",
                            messageAdapter.getS3ObjectId())
                            + "Retrying to submit the message timer via SQS since "
                            + "the retries have not yet exceeded the "
                            + String.format("maximum configured retries (Retry %d of %d)",
                            receiveCount, maxRetries)
            );
            return true;
        }
        messageAdapter.getMessageLogger().error(
                String.format(err.getClass().getSimpleName() + " found for message with key: %s, ",
                        messageAdapter.getS3ObjectId())
                        + " and the retries have exceeded the "
                        + String.format("maximum configured number (Retry %d of %d), ",
                        receiveCount, maxRetries
                )
                        + "so sending it to DLQ",
                err
        );
        return false;
    }

    /**
     * Upload outgoing messages to s3 and publish them to kafka. Handle errors encountered during this process.
     *
     * @param holder         Message Holder
     * @param messages       List of messages to publish
     * @param consumerRecord ConsumerRecord of message that its processing lead to publishing
     * @param isFirstCall    Indicate if this is the first call to this method. If it is, handle the encountered
     *                       error, else return it
     * @param sample         Timer sample
     * @return Completable
     */
    private Completable uploadAndPublishMessages(MessageHolder holder, List<MPFPayloadBase> messages,
                                                 KafkaConsumerRecord<String, String> consumerRecord,
                                                 boolean isFirstCall, Timer.Sample sample) {
        MessageAdapter adapter = holder.getMessageAdapter();
        Map<String, Pair<SendSpanContext, Message>> procesingIdToSpanContextMap =
                buildSendSpanContextByMessageProcessingIdMap(adapter, messages);
        return adapter.uploadMessagesToS3(messages)
                .flatMap(kafkaMessageList -> getKafkaMessagesToPublish(holder, kafkaMessageList)
                        .map(outboundKafkaList -> Pair.of(kafkaMessageList, outboundKafkaList)))
                .flatMapCompletable(pair ->
                        processOutgoingMessages(adapter, pair.getLeft(), pair.getRight(),
                                procesingIdToSpanContextMap, consumerRecord))
                .onErrorResumeNext(err -> {
                    if (isFirstCall && !MPFErrorHandlingUtil.isErrorMessageType(adapter.getMessageType(),
                            pipelineManager.getModuleContext().getApplicationName())) {
                        return handlePostMessageProcessingError(adapter, err)
                                .onErrorResumeNext(error -> {
                                    Throwable errorToHandle = shouldFailImmediately(error, adapter.getModuleContext())
                                            ? error
                                            : new MPFPostProcessingException("Error encountered while handling previous"
                                            + " error: " + err.getMessage(), error);
                                    return updateAndReturnMessageForError(
                                            adapter, consumerRecord, errorToHandle, sample);
                                })
                                .flatMapCompletable(errorMsgs -> uploadAndPublishMessages(holder,
                                        errorMsgs, consumerRecord, false, sample));
                    } else {
                        return shouldFailImmediately(err, adapter.getModuleContext())
                                ? Completable.error(err)
                                : updateAndReturnMessageForError(adapter, consumerRecord,
                                    new MPFPostProcessingException(EXCEPTION_THROWN_PUBLISHING_MESSAGES, err), sample)
                                .flatMap(adapter::uploadMessagesToS3)
                                .flatMap(kafkaMessageList ->
                                        getKafkaMessagesToPublish(holder, kafkaMessageList)
                                                .map(outboundKafkaList ->
                                                        Pair.of(kafkaMessageList, outboundKafkaList)))
                                .flatMapCompletable(pair -> processOutgoingMessages(adapter,
                                        pair.getKey(), pair.getRight(), procesingIdToSpanContextMap, consumerRecord));
                    }
                });
    }

    /**
     * Get the list of Kafka message wrappers to publish to Kafka now.
     *
     * @param messageHolder                  Message holder
     * @param s3MessageKeyToMessageMap Map of s3MessageKey to outgoing message
     * @return Single list of wrapped Kafka messages to publish
     */
    protected Single<List<KafkaOutboundMessageWrapper>> getKafkaMessagesToPublish(
            MessageHolder messageHolder, Map<String, MPFPayloadBase> s3MessageKeyToMessageMap) {
        return messageHolder.getMessageAdapter().createKafkaMessages(s3MessageKeyToMessageMap, config);
    }

    /**
     * Set the message service on the message in error if it is not present. This is needed for DLQ indexing.
     *
     * @param messageAdapter    MessageAdapter
     * @param processor         TLMessageProcessor
     */
    private void setMessageServiceIfNeeded(MessageAdapter messageAdapter, TLMessageProcessor processor) {
        Message message = (Message) messageAdapter.getMessage();
        if (Objects.isNull(message.getMessageService())) {
            message.setMessageService(processor.getMessageService());
        }
    }

    /**
     * Handle an error encountered in pre-message processing
     *
     * @param messageAdapter    Adapter
     * @param error             Encountered error
     * @return                  Single list of outgoing messages
     */
    private Single<List<MPFPayloadBase>> handlePreMessageProcessingError(MessageAdapter messageAdapter,
                                                                         Throwable error) {
        return handlePreOrPostMessageProcessingError(messageAdapter, error, false);
    }

    /**
     * Handle an error encountered in post-message processing
     *
     * @param messageAdapter    Adapter
     * @param error             Encountered error
     * @return                  Single list of outgoing messages
     */
    private Single<List<MPFPayloadBase>> handlePostMessageProcessingError(MessageAdapter messageAdapter,
                                                                         Throwable error) {
        return handlePreOrPostMessageProcessingError(messageAdapter, error, true);
    }

    /**
     * Handle any errors that occur before processMessage is called on the Processor.
     *
     * @param messageAdapter    Adapter for failed message
     * @param error             Encountered error
     * @param wasHandlerInvoked Indicate if handler was invoked
     * @return Single list of messages
     */
    private Single<List<MPFPayloadBase>> handlePreOrPostMessageProcessingError(MessageAdapter messageAdapter,
                                                                               Throwable error,
                                                                               boolean wasHandlerInvoked) {
        String preOrPost = wasHandlerInvoked ? "post" : "pre";
        messageAdapter.getMessageLogger().error("Error encountered in " + preOrPost + " message processing", error);
        Message message = (Message) messageAdapter.getMessage();
        MPFIntermediateMessageV2 messageV2 = new MPFIntermediateMessageV2(message)
                .withContextLogger(messageAdapter.getMessageLogger())
                .withMessageStateHolder(messageAdapter.getMessageStateToUpdate());

        return MPFErrorHandlingUtil.handleMessageError(messageV2, message.getStack(),
                        message.getContext().getHeaders().getStack(), messageAdapter.getModuleContext(), true, error,
                        messageAdapter.getMpfS3Helper(), wasHandlerInvoked)
                .doOnSuccess(x -> messageAdapter.setErrorMessageState());
    }

    /**
     * Processes the outgoing messages. Checks for an error and returns Single(true)
     * to trigger kafka commit at the consumer record. If no error is found, calls
     * handleKafkaTransaction on the producer. Returns Single(false) if producer
     * commits the message to kafka.
     *
     * @param messageAdapter message adapter
     * @param outputMessages list of triples of topic names and kafka json messages and message type.
     *                       message type will be used to check for an error message.
     * @param consumerRecord input kafka consumer record
     * @return Completable
     */
    private Completable processOutgoingMessages(MessageAdapter messageAdapter,
                                                Map<String, MPFPayloadBase> kafkaMessageList,
                                                List<KafkaOutboundMessageWrapper> outputMessages,
                                                Map<String, Pair<SendSpanContext, Message>>
                                                        msgProcesingIdToSpanContextMap,
                                                KafkaConsumerRecord<String, String> consumerRecord) {
        var messageLogger = messageAdapter.getMessageLogger();
        if (outputMessages.isEmpty()) {
            messageLogger.debug("outputMessages is empty.");
            return Completable.fromAction(() -> {
                var lp = ((Message) messageAdapter.getMessage()).getContext().getHeaders().getLicensePlate();
                messageLogger
                        .info("Rohan TL-96095: Removing Otel Context for LP: {}, for msgService: {}, msgType: {}",
                                lp, messageAdapter.getMessageService(), messageAdapter.getMessageType());
                LocalOTelContextMap.remove(lp);
            });
        } else {
            //Only need to check the first message type because if there is an error there
            //will only be one message in the list.
            String messageType = messageAdapter.getMessageType();
            if (MPFErrorHandlingUtil.isErrorMessageType(messageType, appName)
                    && StringUtils.isEmpty(outputMessages.get(0).getTopicName())) {
                messageLogger.warn("No dead letter has been configured, the message will be just committed");
                return Completable.complete();
            }
        }

        messageLogger
                .info("Rohan TL-96095: tracing processOutgoingMessages, outputMessages: {}, service: {}, type: {}",
                        outputMessages.size(),  messageAdapter.getMessageService(), messageAdapter.getMessageType());
        return Observable.fromIterable(outputMessages)
                .flatMapCompletable(wrapper ->
                        MPFKafkaProducer.getInstance()
                                .publishKafkaMessage(wrapper)
                                .doOnEvent(ex -> {
                                    messageLogger.info("Rohan TL-96095: S3 Msg key id: {}", wrapper.getS3MessageKey());
                                    var msg = kafkaMessageList.get(wrapper.getS3MessageKey());
                                    if (msg != null) {
                                        var processingId = ((Message) msg).getMessageProcessingId();
                                        messageLogger.info("Rohan TL-96095: processing id: {}", processingId);
                                        var pair = msgProcesingIdToSpanContextMap.get(processingId);
                                        if (Objects.nonNull(pair)) {
                                            var spanContext = pair.getKey();

                                            if (nonNull(spanContext) && nonNull(spanContext.operation)) {
                                                messageLogger.info("Rohan TL-96095: spanContext type: {}",
                                                        spanContext.opInfo.getMessageType());
                                                endSpan(openTelemetryClient, messageLogger,
                                                        spanContext.operation, spanContext.opInfo, ex);
                                            }
                                        }
                                    } else {
                                        messageLogger.info("Rohan TL-96095: Message not foung in kafkaMessageList");

                                    }
                                })
                                .andThen(Completable.defer(() -> tagFileIfNeeded(messageAdapter, wrapper))))
                .andThen(Completable.fromAction(() -> {
                    var lp = ((Message) messageAdapter.getMessage()).getContext().getHeaders().getLicensePlate();
                    messageLogger.info(
                            "Rohan TL-96095: Removing Otel Context for LP: {}, for msgService: {}, msgType: {}",
                            lp, messageAdapter.getMessageService(), messageAdapter.getMessageType());
                    LocalOTelContextMap.remove(lp);
                }));
    }

    private Map<String, Pair<SendSpanContext, Message>> buildSendSpanContextByMessageProcessingIdMap(
            MessageAdapter adapter, List<MPFPayloadBase> messages) {
        Map<String, Pair<SendSpanContext, Message>> msgProcesingIdToSpanContext = new HashMap<>();
        messages.forEach(payloadBase -> {
            Message message = (Message) payloadBase;
            startSendSpan(message, adapter)
                    .map(spanContext -> msgProcesingIdToSpanContext.put(
                            message.getMessageProcessingId(), Pair.<SendSpanContext, Message>of(spanContext, message)));
        });
        return msgProcesingIdToSpanContext;
    }

    /**
     * If a MPFS3TagFile was provided with the outgoing message, tag the file with the MPF_MESSAGE_SENT tag.
     *
     * @param adapter   Message Adapter
     * @param message   Outgoing message
     * @return Completable
     */
    public static Completable tagFileIfNeeded(MessageAdapter adapter, KafkaOutboundMessageWrapper message) {
        if (Objects.isNull(message.getMpfS3TagFile())) {
            adapter.getMessageLogger().debug(() -> "No MPFS3TagFile found. No tags will be added");
            return Completable.complete();
        }
        Completable response;
        MPFS3TagFile tagFile = message.getMpfS3TagFile();
        String key = generateS3Prefix(adapter, ((Message) adapter.getMessage()).getContext().getHeaders(),
                message.getMpfS3TagFile());
        if (tagFile.isShouldAppendTag()) {
            adapter.getMessageLogger().debug(() -> "Appending MPF_MESSAGE_SENT tag to: " + key);
            response = adapter.getMpfS3Helper().getObjectTags(key, tagFile.getS3TypeEnum())
                    .flatMapCompletable(tags -> adapter.getMpfS3Helper()
                            .addMessageSentTag(key,
                                    tagFile.getS3TypeEnum(),
                                    message.getS3MessageKey(),
                                    new ArrayList<>(tags)));
        } else {
            adapter.getMessageLogger().debug(() -> "Overwriting tags with MPF_MESSAGE_SENT for file: " + key);
            response = adapter.getMpfS3Helper().addMessageSentTag(key, tagFile.getS3TypeEnum(),
                    message.getS3MessageKey());
        }
        return response.onErrorComplete(err -> {
            adapter.getMessageLogger().error("Error getting or setting tags "
                    + "associated with outgoing message file: "
                    + message.getMpfS3TagFile().getS3Key()
                    + " published from message with key: "
                    + adapter.getS3ObjectId(), err);
            return true;
        });
    }

    /**
     * Generate the prefix used by the WV S3 Client and append the relative key.
     *
     * @param adapter   Message Adapter
     * @param tagFile   Tag File
     * @return  String key
     */
    private static String generateS3Prefix(MessageAdapter adapter, HeadersInternalRequestHeaderV2 headers,
                                           MPFS3TagFile tagFile) {
        return String.format("%s/%s/%s/ownerid=%s/%s",
                tagFile.getS3TypeEnum().toString().toLowerCase(),
                headers.getDataspace(),
                adapter.getModuleContext().getApplicationName(),
                headers.getContext().getOwnerId(),
                tagFile.getS3Key());
    }

    /**
     * Determines if a message needs to be skipped. If it does, sets the value on the
     * message adapter to be checked later. A message would need to be skipped if the
     * destination message service does not exist for the incoming message. This should
     * never happen but is a catch-all in case a message is sent with an incorrect destination.
     *
     * @param messageAdapter message adapter
     * @param transactionRuntimeServicesArray string of message services array for transaction workflows
     */
    private void checkIfNeedToBeSkipped(MessageAdapter messageAdapter, String transactionRuntimeServicesArray) {
        String messageService = messageAdapter.getMessageService();
        TLMessageHandlerRegistry messageHandlerRegistry = getMessageHandlerRegistry();
        MPFMessageClass messageClass = messageAdapter.getMessageClass();
        // If destination message service doesn't exist, skip the message.
        if (MPFMessageClass.TRANSACTION_REQUEST.equals(messageClass)
                || (MPFMessageClass.TRANSACTION_RESPONSE.equals(messageClass)
                && !messageAdapter.hasCompletedTransactionWorkflow())) {
            if (!StringUtils.contains(transactionRuntimeServicesArray, messageService)) {
                messageAdapter.getMessageLogger().info("Message flow service, {}, not associated to application.",
                        messageService);
                messageAdapter.setSkipMessage(true);
            }
        } else if (!StringUtils.isEmpty(messageService) && MPFMessageClass.ERROR_RESPONSE != messageClass
                && !messageHandlerRegistry.getDeciderHandlers().doesMessageServiceExist(messageService)
                && !messageHandlerRegistry.getActivityHandlers().doesMessageServiceExist(messageService)) {
            messageAdapter.getMessageLogger()
                    .info("No message service found for request/response with service name: " + messageService);
            messageAdapter.getMessageLogger()
                    .debug(() -> "Available decider message services: " + messageHandlerRegistry
                            .getDeciderHandlers().getAllMessageServices().stream()
                            .map(Object::toString).collect(Collectors.joining(", ")));
            messageAdapter.getMessageLogger()
                    .debug(() -> "Available activity message services: " + messageHandlerRegistry
                            .getActivityHandlers().getAllMessageServices().stream()
                            .map(Object::toString).collect(Collectors.joining(", ")));
            if (pipelineManager.getModuleContext().getApplicationName()
                    .equals(messageAdapter.getAppNameFromService())) {
                messageAdapter.getMessageLogger().error(String.format("No registered message service was found for %s, "
                        + "but the service belongs to this app", messageService));
            } else {
                messageAdapter.setSkipMessage(true);
            }
        }
        if (MPFMessageClass.FACT.equals(messageClass) && StringUtils.isEmpty(messageService)) {
            Set<String> messageServices = messageHandlerRegistry.getNotificationHandlers()
                    .getNotificationMessageServicesForMessageType(messageAdapter.getMessageType());
            if (messageServices.isEmpty()) {
                messageAdapter.getMessageLogger().info(() -> "Fact has no message service defined for messageType: "
                        + messageAdapter.getMessageType());
                messageAdapter.setSkipMessage(true);
                messageAdapter.getMessageLogger()
                        .debug(() -> "Available fact message services: " + messageHandlerRegistry
                                .getNotificationHandlers().getAllMessageServices().stream()
                                .map(Object::toString).collect(Collectors.joining(", ")));
            }
        }
    }

    /**
     * Fetches the message handler FQN's.
     *
     * @param messageAdapter    message adapter
     *
     * @return map of messageHandlerFQN and ownerId
     */
    private Single<Map<String, String>> getMessageHandlerFQNs(MessageAdapter messageAdapter) {
        MPFMessageClass messageClass = messageAdapter.getMessageClass();
        String messageType = messageAdapter.getMessageType();
        pipelineManager.getContextLogger()
                .debug(() -> String.format("getMessageHandlerFQNs messageClass: %s, messageType: %s, "
                        + "messageService: %s", messageClass,
                messageAdapter.getMessageType(), messageAdapter.getMessageService()));
        Set<String> messageServices;
        if (isTransactionWorkflowClass(messageClass) && !messageAdapter.hasCompletedTransactionWorkflow()) {
            return getFqnForDefaultHandler(messageAdapter)
                    .flatMap(pair -> {
                        Map<String, String> map = Maps.newHashMap();
                        map.put(pair.getLeft(), pair.getRight());
                        return Single.just(map);
                    });
        } else if (StringUtils.equals(messageType, GlobalConstants.MPF_WORLDVIEW_DOCUMENT_OBJECT_MESSAGE_TYPE)) {
            return getFqnForDefaultHandler(messageAdapter)
                    .flatMap(pair -> {
                        pipelineManager.getContextLogger().debug(() ->
                                String.format("document object routing: pair.left: %s, "
                                        + "pair.right: %s", pair.getLeft(), pair.getRight()));
                        Map<String, String> map = Maps.newHashMap();
                        map.put(pair.getLeft(), pair.getRight());
                        return Single.just(map);
                    });
        } else if (messageClass != MPFMessageClass.ERROR_RESPONSE) {
            // Means this is pub sub for fact
            if (MPFMessageClass.FACT.equals(messageClass) && messageAdapter.getMessageService() == null) {
                messageServices = getMessageHandlerRegistry().getNotificationHandlers()
                        .getNotificationMessageServicesForMessageType(messageAdapter.getMessageType());
            } else {
                // For facts, it could also have a destination service if it's a retry instead of the first time publish
                messageServices = Optional.ofNullable(messageAdapter.getMessageService())
                        .map(Set::of)
                        .orElseGet(Set::of);
            }
            return Observable.fromIterable(messageServices)
                    .flatMapSingle(messageService -> includePrefixForFQN(messageAdapter, messageService))
                    .toMap(Pair::getLeft, Pair::getRight);
        } else {
            //Is Error Message Response
            return includePrefixForFQNForErrorMessage(messageAdapter)
                    .flatMap(pair -> {
                        Map<String, String> map = Maps.newHashMap();
                        map.put(pair.getLeft(), pair.getRight());
                        return Single.just(map);
                    });
        }
    }

    /**
     * Get the processors for a message.
     *
     * @param message       MPF payload base
     * @param messageHolder Message holder
     * @return Single Map of processors
     */
    protected Single<Map<TLMessageProcessor, MPFPayloadBase>> getMessageProcessors(MPFPayloadBase message,
                                                                                MessageHolder messageHolder) {
        return getMessageProcessors(messageHolder.getMessageAdapter(), message);
    }

    /**
     * Collects the message processors. Creates a list of message payload and message processor pairs.
     * The payload will be paired with its corresponding processor.
     *
     * @param messageAdapter    message adapter
     * @param mpfPayload        incoming message payload
     *
     * @return list of pairs of message payload and message processor
     */
    private Single<Map<TLMessageProcessor, MPFPayloadBase>> getMessageProcessors(
            MessageAdapter messageAdapter, MPFPayloadBase mpfPayload) {
        return Single.just(mpfPayload)
                .flatMap(messageInternal -> {
                    MPFMessageClass messageClass = messageAdapter.getMessageClass();
                    return getMessageHandlerFQNs(messageAdapter)
                            .flatMap(msgHandlerFQNs -> {
                                TLMessageHandlersRepo repository;
                                TLMessageHandlerRegistry messageHandlerRegistry = getMessageHandlerRegistry();
                                switch (messageClass) {
                                    case FACT:
                                        repository = messageHandlerRegistry.getNotificationHandlers();
                                        break;
                                    case ACTIVITY_REQUEST:
                                        repository = messageHandlerRegistry.getActivityHandlers();
                                        break;
                                    case ACTIVITY_RESPONSE:
                                    case DECIDER_REQUEST:
                                    case DECIDER_RESPONSE:
                                        repository = messageHandlerRegistry.getDeciderHandlers();
                                        break;
                                    case TRANSACTION_REQUEST:
                                        repository = messageHandlerRegistry.getTransactionWorkflowHandlers();
                                        break;
                                    case TRANSACTION_RESPONSE:
                                        if (messageAdapter.hasCompletedTransactionWorkflow()) {
                                            repository = messageHandlerRegistry.getDeciderHandlers();
                                        } else {
                                            repository = messageHandlerRegistry.getTransactionWorkflowHandlers();
                                        }
                                        break;
                                    case ERROR_RESPONSE:
                                        repository = messageHandlerRegistry.getErrorHandlers();
                                        break;
                                    default:
                                        String errMsg = "Invalid message class: " + messageClass;
                                        return Single.error(new MPFInternalServerErrorException(errMsg));
                                }

                                return getMessageProcessorsFromRepo(messageAdapter, msgHandlerFQNs, repository,
                                        messageAdapter.getMessageType())
                                        .map(processorList -> processorList.entrySet().stream()
                                                .collect(Collectors.toMap(Map.Entry::getKey,
                                                        entrySet -> messageAdapter.cloneMessage()
                                                                .withOwnerId(entrySet.getValue()))
                                                ));
                            });
                });
    }

    /**
     * Gets the message processor from the message handler repo based on the FQN.
     * Returns the list of pairs of owner ids with the corresponding message processor.
     *
     * @param messageAdapter      message adapter
     * @param messageHandlerFQNs  list of pairs of owner ID and message handler FQN's
     * @param messageHandlersRepo message handler repo containing all message processors
     * @param messageType         input message type
     * @return map of message processors and ownerId
     */
    private Single<Map<TLMessageProcessor, String>> getMessageProcessorsFromRepo(
            MessageAdapter messageAdapter, Map<String, String> messageHandlerFQNs,
            TLMessageHandlersRepo messageHandlersRepo, String messageType) {
        return Observable.fromIterable(messageHandlerFQNs.entrySet())
                .map(messageHandlerFQN -> {
                    messageAdapter.getMessageLogger().debug("Looking up message processor for FQN {}",
                            messageHandlerFQN.getKey());
                    Optional<TLMessageProcessor> messageProcessorOptional =
                            messageHandlersRepo.getMessageHandler(messageHandlerFQN.getKey());
                    if (messageProcessorOptional.isEmpty()) {
                        if (messageHandlersRepo instanceof TLDeciderHandlersRepo) {
                            messageAdapter.getMessageLogger().debug("Lookup default decider for {}",
                                    messageHandlerFQN);
                            // look up if there is a default decider
                            String defaultDeciderFQN = messageHandlerFQN.getKey()
                                    .replace(messageType, DEFAULT_DECIDER_MESSAGE_TYPE);
                            messageProcessorOptional = messageHandlersRepo.getMessageHandler(defaultDeciderFQN);
                        } else if (messageHandlersRepo instanceof TLErrorHandlersRepo) {
                            messageAdapter.getMessageLogger().debug("Looking up default error handler");
                            messageProcessorOptional = messageHandlersRepo
                                    .getMessageHandler(DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE);
                        } else if (messageHandlersRepo instanceof TLTransactionWorkflowHandlersRepo) {
                            // look up if there is a transaction workflow handler
                            // (main goes to *, sub goes to specific service)
                            String serviceReplacement = MPFMessageClass.TRANSACTION_REQUEST.equals(
                                    messageAdapter.getMessageClass()) && StringUtils.equals(
                                            MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE, messageAdapter.getMessageType())
                                    ? TRANSACTION_WORKFLOW_MESSAGE_SERVICE : DEFAULT_TRANSACTION_SERVICE;
                            String mfRuntimeDeciderFQN = messageHandlerFQN.getKey()
                                    .replace(messageAdapter.getMessageService(), serviceReplacement)
                                    .replace(messageType, MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE);
                            messageProcessorOptional = messageHandlersRepo.getMessageHandler(mfRuntimeDeciderFQN);
                        }
                    }
                    if (messageProcessorOptional.isEmpty()) {
                        String log = "Message handler " + messageHandlerFQN
                                + " not found, did the handler register successfully on module startup?";
                        messageAdapter.getMessageLogger().info(log);
                        throw new NotFoundException(log);
                    }
                    return Pair.of(messageProcessorOptional, messageHandlerFQN.getValue());
                })
                .filter(processor -> processor.getLeft().isPresent())
                .map(pair -> Pair.of(pair.getLeft().get(), pair.getRight()))
                .toMap(Pair::getLeft, Pair::getRight);
    }

    /**
     * Creates the FQN with the prefix.
     *
     * @param messageAdapter     message adapter
     * @param messageServiceName message service name
     *
     * @return pair of message handler FQN (with the prefix) and owner id
     */
    private Single<Pair<String, String>> includePrefixForFQN(MessageAdapter messageAdapter,
                                                             String messageServiceName) {
        String messageType = messageAdapter.getMessageType();
        String owner = messageAdapter.getContextualOwner();

        if (PropertiesUtils.disableRouting()) {
            return Single.just(Pair.of(StringUtils.joinWith(COLON_DELIMITER, messageServiceName, messageType), owner));
        }

        return prefixLookupManager.getMsgHandlerPrefix(appName, owner, messageServiceName, messageType,
                        messageAdapter.getMessageClass(), allowPrometheusFallback)
                .map(pair -> Pair.of(pair.getLeft() + StringUtils.joinWith(COLON_DELIMITER, messageServiceName,
                        messageType), pair.getRight()));
    }

    /**
     * Gets the FQN of a default handler.
     *
     * @param messageAdapter message adapter
     * @return pair of message handler FQN and owner id
     */
    protected Single<Pair<String, String>> getFqnForDefaultHandler(MessageAdapter messageAdapter) {
        String owner = messageAdapter.getContextualOwner();
        String messageType = messageAdapter.getMessageType();
        String messageService = messageAdapter.getMessageService();
        return Single.just(Pair.of(StringUtils.joinWith(COLON_DELIMITER, messageService, messageType), owner));
    }

    /**
     * Creates the FQN with the prefix.
     *
     * @param messageAdapter    message adapter
     *
     * @return pair of message handler FQN (with the prefix) and owner id
     */
    private Single<Pair<String, String>> includePrefixForFQNForErrorMessage(MessageAdapter messageAdapter) {
        String owner = messageAdapter.getContextualOwner();

        if (PropertiesUtils.disableRouting()) {
            return Single.just(Pair.of(messageAdapter.getMessageService(), owner));
        }

        return prefixLookupManager.getErrorMsgHandlerPrefix(appName, owner, messageAdapter.getMessageService(),
                        pipelineManager.getModuleContext().getPrefix(), messageAdapter.getDefaultMessageHandlerOwner(),
                        allowPrometheusFallback)
                .map(pair -> Pair.of(pair.getLeft() + StringUtils.joinWith(COLON_DELIMITER,
                        messageAdapter.getMessageService()), pair.getRight()));

    }

    private void updateRecordWithMessageId(MessageAdapter messageAdapter,
                                                             KafkaConsumerRecord<String, String> consumerRecord,
                                                             OffsetTracker offsetTracker) {
        getMessageProcessingIdTypePair(messageAdapter)
                .ifPresent(messageProcessingIdTypePair ->
                        offsetTracker.updateRecordWithMessageId(consumerRecord, messageProcessingIdTypePair));

    }

    private Optional<Pair<String, String>> getMessageProcessingIdTypePair(MessageAdapter messageAdapter) {
        if (messageAdapter.getMessage() instanceof Message) {
            var message = (Message) messageAdapter.getMessage();
            return Optional.of(Pair.of(message.getMessageProcessingId(), message.getMessageType()));
        }
        return Optional.empty();
    }

    /**
     * method to record counter metrics data
     *
     * @param metricEnum metricEnum
     * @param ex         exception
     */
    protected void recordCounterMetricData(String metricEnum, Throwable ex) {
        mpfMetricRegistry.getCounter(metricEnum + ".counter").increment(1);
        // record success and failure metrics
        if (ex == null) {
            // success
            mpfMetricRegistry.getSuccessCounter(metricEnum + ".success.counter").increment(1);
        } else {
            // failure
            mpfMetricRegistry.getFailureCounter(metricEnum + ".failure.counter",ex).increment(1);
        }
    }

    /**
     * method to record timer metrics data
     *
     * @param metricEnum metricEnum
     */
    protected void recordTimerMetricData(String metricEnum, Timer.Sample sample, Throwable ex) {
        long time = sample.stop(mpfMetricRegistry.getTimer(metricEnum));

        // record success and failure metrics
        if (ex == null) {
            // success
            mpfMetricRegistry.getSuccessTimer(metricEnum).record(time, TimeUnit.NANOSECONDS);
        } else {
            // failure
            mpfMetricRegistry.getFailureTimer(metricEnum, ex).record(time, TimeUnit.NANOSECONDS);
        }
    }

    /**
     * Wrapper to wrap the result of the APIs in their respective metrics
     *
     * @param action action
     * @param metric metric
     * @return Completable
     */
    public Completable wrapInMetricsCompletable(Completable action, String metric) {
        return Single.fromCallable(Timer::start)
                .flatMapCompletable(sample ->
                        action.doOnEvent(ex -> {
                            recordCounterMetricData(metric, ex);
                            recordTimerMetricData(metric, sample, ex);
                        })).observeOn(Schedulers.io());
    }

    /**
     * Handles error for SQS retry or DLQ when MPFPoisonMessageException is thrown
     *
     * @param messageHolder  Message holder
     * @param consumerRecord Consumer record
     * @param err The MPFPoisonMessageException that was thrown
     * @return Completable
     */
    public Completable handleMPFPoisonMessageException(
            MessageHolder messageHolder, KafkaConsumerRecord<String, String> consumerRecord, Throwable err) {
        Timer.Sample sample = Timer.start();
        return updateAndReturnMessageForError(messageHolder.getMessageAdapter(), consumerRecord, err, sample)
                .flatMapCompletable(messages -> uploadAndPublishMessages(
                    messageHolder, messages, consumerRecord, true, sample
                ));
    }

    /**
     * Updates the value of allowPrometheusFallback.
     * Useful when there is a change in pipeline manager that can affect this value
     */
    public void updateAllowPrometheusFallback() {
        this.allowPrometheusFallback = allowPrometheusFallback();
    }

    private Try<SendSpanContext> startSendSpan(Message message,
                                               MessageAdapter messageAdapter) {
        ModuleContext moduleContext = messageAdapter.getModuleContext();
        TraceMessageOperationInformation opInfo = buildSpanOperationInfo(message, moduleContext, SEND_MESSAGE);

        AtomicReference<TLOperation> opRef = new AtomicReference<>();
        return initiateSpan(openTelemetryClient,
                messageAdapter.getMessageLogger(), opInfo, message.getContext().getHeaders())
                .onSuccess(opRef::set)
                .map(ign -> new SendSpanContext(opInfo, opRef.get()));
    }


    /**
     * Builds the operation information needed for the OpenTelemetry span.
     * @param message           MPF Message
     * @param moduleContext     module context
     * @param spanOperationType Span Operation Type
     * @return Operation information for message tracing
     */
    private static TraceMessageOperationInformation buildSpanOperationInfo(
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

    private static final class SendSpanContext {
        private final TraceMessageOperationInformation opInfo;
        private final TLOperation operation;

        SendSpanContext(TraceMessageOperationInformation opInfo,
                            TLOperation operation) {
            this.opInfo = opInfo;
            this.operation = operation;
        }
    }

}
