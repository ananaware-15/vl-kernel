/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.tracelink.dnp.adminutils.mpf.SizeBasedProcessorClass;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.MpfConfigurationSettingTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.MpfSqsConfigurationTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.circuitbreaker.monitor.ResourceCircuitBreakerMonitor;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.kafka.TLKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MPFKafkaClient;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.controller.MPFBatchController;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.offsetmanagement.BatchOffsetManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.offsetmanagement.OffsetManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.ParallelKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.ParallelSqsConsumer;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.PartitionQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.ProcessingManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.RebalanceNotifier;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.SqsPartitionQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.SizeBasedWorkClassification;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.BaseWorkQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SimpleWorkQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SizeBasedWorkQueueManager;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsMessage;
import com.tracelink.dnp.sdk.utils.ApplicationCollection;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordImpl;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang3.BooleanUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager.DEFAULT_MPF_SQS_CONFIGURATION;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getTimeNow;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.SEPARATE_CONSUMERS_PER_TOPIC;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.SEPARATE_CONSUMERS_PER_TOPIC_DEFAULT;

/**
 * The class for message pipeline
 */
public class TLMessagePipeline {
    private final TLMessagePipelineManager pipelineManager;
    private final ActionFetchAppMessageInfoMessagePipelineTypeDef config;
    private final MpfSqsConfigurationTypeDefinition sqsConfig;
    private final String name;
    private final int numberOfConsumers;
    private final long shutdownCheckMaxWaitingTime;

    private final Set<PauseType> activePauseTypes = new HashSet<>();
    private boolean areConsumersPaused;
    private long healthCheckTimerId;
    private static final String BYPASS_HEALTH_CHECK_PAUSE_CONFIG_KEY = "bypassHealthCheckPause";
    public static final String BATCH_CONSUMER_MAX_POLL_RECORDS_KEY = "batchConsumerMaxPollRecords";
    public static final String BATCH_CONSUMER_MAX_CONCURRENT_MESSAGES_KEY = "batchConsumerMaxConcurrentMessages";
    private static final boolean BYPASS_HEALTH_CHECK_PAUSE_DEFAULT = false;
    private static final String SIZE_BASED_CLASSIFICATION = "SIZE_BASED";

    private final MPFKafkaConfig consumerConfig;
    // List of mpfConsumers
    private final List<TLKafkaConsumer> mpfKafkaConsumers;
    // a 30-second buffer
    private static final int SHUTDOWN_WAIT_BUFFER_MS = 30 * 60 * 1000;
    private final Map<String, Set<String>> throttlingOptOuts;
    public static final int DEFAULT_MAX_WAIT_CYCLES = 4;
    // SQS-related constants/fields
    public static final String QUEUE_URL_HEADER = "QUEUE_URL_HEADER";
    public static final String RECEIPT_HANDLE_HEADER = "RECEIPT_HANDLE_HEADER";
    public static final String S3_EXCEPTION_ENCOUNTERED_HEADER = "S3_EXCEPTION_ENCOUNTERED_HEADER";
    public static final String SQS_PROCESSING_EXCEPTION_ENCOUNTERED_HEADER =
            "SQS_PROCESSING_EXCEPTION_ENCOUNTERED_HEADER";
    public static final String SQS_THROTTLING_ERROR_ENCOUNTERED_HEADER = "SQS_THROTTLING_ERROR_ENCOUNTERED_HEADER";
    public static final String MESSAGE_ID_HEADER = "MESSAGE_ID_HEADER";
    public static final String INITIAL_DELAY_HEADER = "INITIAL_DELAY_HEADER";
    public static final String RECEIVE_COUNT_HEADER = "RECEIVE_COUNT_HEADER";
    private final MPFSqsClient mpfSqsClient;
    // Parallel Consumer Components
    private PartitionQueueManager partitionQueueManager;
    private BaseWorkQueueManager workQueueManager;
    private BaseWorkQueueManager sqsWorkQueueManager;
    private OffsetManager offsetManager;
    private ProcessingManager processingManager;
    private RebalanceNotifier rebalanceNotifier;
    private ParallelKafkaConsumer parallelKafkaConsumer;

    /**
     * The constructor for TLMessagePipeline
     *
     * @param pipelineManager          Pipeline Manager for the app
     * @param config                   MessagePipeline config
     * @param deadletterQueueTopicName the deadletter queue topic name
     * @param mpfSqsClient             SQS Client
     */
    public TLMessagePipeline(TLMessagePipelineManager pipelineManager,
                             ActionFetchAppMessageInfoMessagePipelineTypeDef config,
                             String deadletterQueueTopicName, MPFSqsClient mpfSqsClient) {
        this.pipelineManager = pipelineManager;
        this.config = config;
        this.name = config.getMessagePipelineName();
        //TODO Message pipeline is in scope of app,
        // number of consumers need to be divided by the number of modules
        this.numberOfConsumers = config.getNumberOfConsumers();
        this.consumerConfig = createMPFKafkaConfig(config, deadletterQueueTopicName);
        this.shutdownCheckMaxWaitingTime = consumerConfig.getConsumerPollIntervalMs()
                + consumerConfig.getMaxMessageProcessingTimeInMins() * 60L * 1000L
                + SHUTDOWN_WAIT_BUFFER_MS;
        this.mpfKafkaConsumers = new ArrayList<>();
        this.mpfSqsClient = mpfSqsClient;

        // Set the DEPLOYMENT pause to 1 and sets areConsumersPaused to true since the pipeline is created after the
        // pause is normally invoked. This will only affect the initial startup when a pod is first started/restarted.
        this.areConsumersPaused = !PropertiesUtils.isLocal();
        if (!PropertiesUtils.isLocal()) {
            activePauseTypes.add(PauseType.DEPLOYMENT);
            activePauseTypes.add(PauseType.SQS_POLL);
        }
        this.throttlingOptOuts = createThrottlingOptOuts(config);

        if (Objects.isNull(config.getMpfSqsConfiguration())) {
            getLogger().warn("MPF SQS Configuration is null. Using the default config");
            sqsConfig = DEFAULT_MPF_SQS_CONFIGURATION;
        } else {
            sqsConfig = config.getMpfSqsConfiguration();
        }
    }

    public MPFSqsClient getMpfSqsClient() {
        return mpfSqsClient;
    }

    /**
     * Creates a map of String topic name to Set of partition group names that are opted out.
     *
     * @param config Config to build map from
     * @return Map of String topic name to set of partition group names.
     */
    private Map<String, Set<String>> createThrottlingOptOuts(
            ActionFetchAppMessageInfoMessagePipelineTypeDef config) {
        return config.getThrottlingOptOuts().stream()
                .collect(Collectors.toMap(optOut -> StringUtils.replace(optOut.getTopicName(), ":", "."),
                        optOut -> optOut.getPartitionGroupNames().stream().collect(Collectors.toUnmodifiableSet())));
    }

    private MPFKafkaConfig createMPFKafkaConfig(ActionFetchAppMessageInfoMessagePipelineTypeDef config,
                                                String deadletterQueueTopicName) {
        Set<String> kafkaTopics = config
                .getTopicsToPoll()
                .stream()
                .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic)
                .collect(Collectors.toSet());

        int batchConsumerMaxConcurrentMessages = getBatchConfigValue(config.getBatchConsumerMaxConcurrentMessages(),
                BATCH_CONSUMER_MAX_CONCURRENT_MESSAGES_KEY, config.getConsumerMaxPollRecords());
        int batchConsumerMaxPollRecords = getBatchConfigValue(config.getBatchConsumerMaxPollRecords(),
                BATCH_CONSUMER_MAX_POLL_RECORDS_KEY,
                config.getBatchMaxSize() * batchConsumerMaxConcurrentMessages);
        return new MPFKafkaConfig()
                .withConsumerMaxPollRecords(config.getConsumerMaxPollRecords())
                .withBatchConsumerMaxPollRecords(batchConsumerMaxPollRecords)
                .withBatchConsumerMaxConcurrentMessages(batchConsumerMaxConcurrentMessages)
                .withConsumerPollIntervalMs(config.getConsumerPollIntervalMs())
                .withMaxMessageProcessingTimeInMins(config.getMaxMessageProcessingTimeInMins())
                .withConsumerGroupName(this.name)
                .withTopicsToPoll(kafkaTopics)
                .withDeadletterQueueTopicName(deadletterQueueTopicName)
                .withBatchProcessingEnabled(config.getIsBatchProcessingEnabled());
    }

    /**
     * Get the value for a positive batch processing config from the app config if the pipeline value is null.
     *
     * @param pipelineValue Value of the config on the message pipeline
     * @param appConfigKey  Key to look up config in app config
     * @param defaultValue  Default value to use if present in neither message pipeline nor app config
     * @return Value of batch processing config
     * @throws IllegalStateException if config value is not greater than 0.
     */
    private int getBatchConfigValue(Integer pipelineValue, String appConfigKey, Integer defaultValue)
            throws IllegalStateException {
        int configValue = Optional.ofNullable(pipelineValue).orElse((int) pipelineManager.getModuleContext()
                .getConfigMap().getOrDefault(appConfigKey, defaultValue));
        if (config.getIsBatchProcessingEnabled() && configValue <= 0) {
            throw new IllegalStateException(String.format("%s was given as %d, but must be greater than 0",
                    appConfigKey, configValue));
        }
        return configValue;
    }

    private boolean getSeparateConsumersConfig() {
        return Optional.ofNullable(config.getAdditionalProperties().get(SEPARATE_CONSUMERS_PER_TOPIC))
                .map(value -> (boolean) value)
                .orElse(SEPARATE_CONSUMERS_PER_TOPIC_DEFAULT);
    }

    private ContextLogger getLogger() {
        return pipelineManager.getContextLogger();
    }

    private ModuleContext getModuleContext() {
        return pipelineManager.getModuleContext();
    }

    private long getHealthCheckFrequency() {
        return getModuleContext().getModuleHealthcheck().getMilliSecondFrequency() / 2L;
    }

    private ApplicationContext getApplicationContext() {
        return ApplicationCollection.get(pipelineManager.getModuleContext());
    }

    private String getApplicationName() {
        return getApplicationContext().getApplicationName();
    }

    /**
     * The method to start message pipeline
     *
     * @return Completable
     */
    public Completable start() {
        getLogger().debug("Message pipeline config: {}", config);
        getLogger().debug("Consumer config: {}", consumerConfig);

        if (shouldStartParallelConsumer()) {
            consumerConfig.withMaxMessageProcessingTimeInMins(config.getParallelConsumer()
                    .getMaxMessageProcessingTimeInMins());

            MPFController controller;
            if (config.getParallelConsumer().getIsBatchProcessingEnabled()) {
                getLogger().info("Parallel Consumer starting WITH batch processing enabled");
                controller = new MPFBatchController(this, consumerConfig);
            } else {
                getLogger().info("Parallel Consumer starting WITHOUT batch processing enabled");
                controller = new MPFController(this, consumerConfig);
            }
            return startParallelConsumer(controller);
        }

        return startPipelineLegacy(new MPFController(this, consumerConfig));
    }

    /**
     * Determine if the config indicates pipeline should be started as parallel consumer or legacy.
     *
     * @return True if pipeline should start parallel consumer, else false
     */
    private boolean shouldStartParallelConsumer() {
        boolean shouldStartPc = Objects.nonNull(config.getIsParallelConsumerEnabled())
                && config.getIsParallelConsumerEnabled();
        if (shouldStartPc && Objects.isNull(config.getParallelConsumer())) {
            getLogger().warn("Message pipeline has isParallelConsumerEnabled == true, but the parallel consumer "
                    + "config is null");
            shouldStartPc = false;
        }
        return shouldStartPc;
    }

    /**
     * Start pipeline using the parallel consumer implementation.
     *
     * @param mpfController Controller
     * @return Completable
     */
    private Completable startParallelConsumer(MPFController mpfController) {
        getLogger().info("Message pipeline is starting parallel consumer");
        ParallelConsumer parallelConsumerConfig = config.getParallelConsumer();
        MPFKafkaClient mpfKafkaClient = new MPFKafkaClient(getLogger().createChildLogger(), pipelineManager.getVertx());
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(pipelineManager.getModuleContext());
        partitionQueueManager = new PartitionQueueManager(parallelConsumerConfig.getPartitionQueueSize(),
                parallelConsumerConfig.getPartitionQueueResumePercentage(), consumerConfig.getConsumerGroupName(),
                mpfKafkaClient, metricRegistry, consumerConfig.getTopicsToPoll(), pipelineManager.getVertx(),
                getLogger().createChildLogger());
        pipelineManager.getSqsPartitionQueueManager().init(config);
        pipelineManager.getParallelSqsConsumer().start(this);
        constructWorkQueueManager(parallelConsumerConfig, metricRegistry);
        constructOffsetManager(parallelConsumerConfig, mpfKafkaClient, metricRegistry);
        processingManager = new ProcessingManager(mpfController, workQueueManager, sqsWorkQueueManager, offsetManager,
                parallelConsumerConfig, getLogger().createChildLogger(),
                pipelineManager::handleSqsRateLimitError, metricRegistry, consumerConfig.getConsumerGroupName());
        parallelKafkaConsumer = new ParallelKafkaConsumer(config, partitionQueueManager, this, mpfKafkaClient,
                getLogger().createChildLogger(), pipelineManager.getVertx());
        rebalanceNotifier = new RebalanceNotifier(partitionQueueManager, workQueueManager, processingManager,
                offsetManager, parallelKafkaConsumer);
        mpfKafkaConsumers.add(parallelKafkaConsumer);
        mpfKafkaClient.setPartitionsAssignedHandler(rebalanceNotifier::onPartitionsAssigned);
        mpfKafkaClient.setPartitionsRevokedHandler(rebalanceNotifier::onPartitionsRevoked);
        mpfKafkaClient.setLatestOffsetsFunction(offsetManager::getLatestOffsets);

        return startHealthCheckTimer()
                .andThen(Completable.defer(parallelKafkaConsumer::init))
                .doOnComplete(() -> {
                    offsetManager.init();
                    getLogger().info("Successfully started message pipeline with parallel consumer");
                });
    }

    private void constructOffsetManager(ParallelConsumer parallelConsumerConfig, MPFKafkaClient mpfKafkaClient,
                                        DefaultMetricRegistry metricRegistry) {
        if (parallelConsumerConfig.getIsBatchProcessingEnabled()) {
            offsetManager = new BatchOffsetManager(this, mpfKafkaClient, metricRegistry);
        } else {
            offsetManager = new OffsetManager(pipelineManager.getVertx(), parallelConsumerConfig, mpfKafkaClient,
                    mpfSqsClient, metricRegistry, consumerConfig.getConsumerGroupName(),
                    getLogger().createChildLogger());
        }
    }

    private void constructWorkQueueManager(ParallelConsumer parallelConsumerConfig,
                                           DefaultMetricRegistry metricRegistry) {
        if (parallelConsumerConfig.getClassificationType().equals(SIZE_BASED_CLASSIFICATION)) {
            this.workQueueManager = createSizeBasedWorkQueueManager(parallelConsumerConfig, metricRegistry);
            this.sqsWorkQueueManager = createSizeBasedWorkQueueManager(parallelConsumerConfig, metricRegistry);
        } else {
            this.workQueueManager = new SimpleWorkQueueManager(partitionQueueManager,
                    parallelConsumerConfig.getDefaultNumberOfProcessors(),
                    parallelConsumerConfig, metricRegistry, pipelineManager.getVertx(),
                    getLogger().createChildLogger());
            this.sqsWorkQueueManager = new SimpleWorkQueueManager(pipelineManager.getSqsPartitionQueueManager(),
                    parallelConsumerConfig.getDefaultNumberOfProcessors(),
                    parallelConsumerConfig, metricRegistry, pipelineManager.getVertx(),
                    getLogger().createChildLogger());
        }
    }

    private BaseWorkQueueManager createSizeBasedWorkQueueManager(ParallelConsumer parallelConsumerConfig,
                                                                 DefaultMetricRegistry metricRegistry) {
        List<?> decodedList = Json.decodeValue(parallelConsumerConfig.getProcessorClassJson(), ArrayList.class)
                .orElseThrow(err -> new RuntimeException("Failed to decode processorClassJson to list for"
                        + " messagePipeline: " + parallelConsumerConfig.getMessagePipelineId(), err));
        List<SizeBasedProcessorClass> processorClassList = new ArrayList<>(Json.convertElements(decodedList,
                        SizeBasedProcessorClass.class)
                .orElseThrow(err -> new RuntimeException("Failed to convert processorClassJson "
                        + "to SizeBasedProcessorClass", err)));

        Map<String, SizeBasedWorkClassification> workClassMap = new HashMap<>();

        processorClassList.forEach(processorClass -> workClassMap.computeIfAbsent(processorClass.getClassName(),
                key -> new SizeBasedWorkClassification(processorClass.getClassName(),
                        processorClass.getNumberOfProcessors(), processorClass.getWhiteListedClasses(),
                        processorClass.getLowerBoundInKb(), processorClass.getIsDefaultClassification())));

        return new SizeBasedWorkQueueManager(partitionQueueManager, workClassMap,
                parallelConsumerConfig, metricRegistry, pipelineManager.getVertx(), getLogger().createChildLogger());
    }

    /**
     * Start the message pipeline with legacy consumers.
     *
     * @param mpfController Controller
     * @return Completable
     */
    private Completable startPipelineLegacy(MPFController mpfController) {
        getLogger().info("Message pipeline is starting legacy consumer(s)");
        if (!getSeparateConsumersConfig()) {
            for (int i = 0; i < numberOfConsumers; i++) {
                mpfKafkaConsumers.add(MPFKafkaConsumer.createConsumer(this, consumerConfig, mpfController, i));
            }
            return startHealthCheckTimer().andThen(Completable.defer(this::startPolls));
        }
        return startLegacyConsumers(mpfController)
                .andThen(Completable.defer(this::startHealthCheckTimer))
                .andThen(Completable.defer(this::startPolls));
    }

    /**
     * Start consumers for the legacy implementation.
     *
     * @param mpfController Controller
     * @return Completable
     */
    private Completable startLegacyConsumers(MPFController mpfController) {
        getLogger().info("Message pipeline is starting legacy consumers");
        return Observable.fromIterable(config.getTopicsToPoll())
                .flatMapSingle(topic -> MPFConfigRetriever.getInstance()
                        .getConfigForMessageTopic(topic))
                .map(topic -> {
                    int maxConsumers = numberOfConsumers > topic.getNumberPartitions()
                            ? topic.getNumberPartitions()
                            : numberOfConsumers;
                    for (int i = 0; i < maxConsumers; i++) {
                        mpfKafkaConsumers.add(MPFKafkaConsumer.createConsumer(this, consumerConfig,
                                mpfController, i, TLMPFKafkaUtils
                                        .convertMPFTopicFQNToKafkaTopic(topic.getMessageTopicFqn())));
                    }
                    return topic;
                })
                .ignoreElements();
    }

    /**
     * Polls sqs for every consumer in the pipeline then processes received messages.
     *
     * @param consumer  Consumer to use for poll processing
     * @return Single of number of messages is the receive message response
     */
    protected Single<Integer> pollSqs(TLKafkaConsumer consumer) {
        if (PropertiesUtils.isLocal()) {
            return Single.just(0);
        }
        if (!activePauseTypes.isEmpty() && activePauseTypes.stream().anyMatch(type -> type != PauseType.SQS_POLL)) {
            return Single.just(-1);
        }
        return mpfSqsClient.receiveMessagesInMpfSqsQueue(getMaxNumberSqsMessages())
                .flatMap(response -> {
                    getLogger().trace("Received response from SQS receiveMessage with {} messages",
                            response.messages().size());
                    List<Pair<MPFSqsMessage, Message>> messages = response.messages().stream()
                            .map(message -> Pair.of(Json.decodeValue(message.body(),
                                            MPFSqsMessage.class).orElseThrow(err ->
                                            new IllegalStateException("Failed to decode MPFSqsMessage", err)),
                                    message))
                            .collect(Collectors.toList());
                    List<KafkaConsumerRecord<String, String>> records = new ArrayList<>();
                    for (Pair<MPFSqsMessage, Message> message : messages) {
                        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(
                                message.getLeft().getTopic(), message.getLeft().getPartition(),
                                message.getLeft().getOffset(), message.getLeft().getKey(),
                                message.getLeft().getValue());
                        consumerRecord.headers().add(RECEIPT_HANDLE_HEADER,
                                message.getRight().receiptHandle().getBytes(StandardCharsets.UTF_8));
                        consumerRecord.headers().add(QUEUE_URL_HEADER,
                                mpfSqsClient.getSqsQueueUrl().getBytes(StandardCharsets.UTF_8));
                        consumerRecord.headers().add(INITIAL_DELAY_HEADER,
                                sqsConfig.getMpfSqsInitialDelayInSeconds()
                                        .toString().getBytes(StandardCharsets.UTF_8));
                        consumerRecord.headers().add(RECEIVE_COUNT_HEADER,
                                message.getRight().attributes()
                                        .get(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT)
                                        .getBytes(StandardCharsets.UTF_8));
                        consumerRecord.headers().add(MESSAGE_ID_HEADER, message.getRight().messageId()
                                .getBytes(StandardCharsets.UTF_8));
                        KafkaConsumerRecord<String, String> record = new KafkaConsumerRecord<>(
                                new KafkaConsumerRecordImpl<>(consumerRecord));
                        records.add(record);
                    }
                    return processSqsMessagesIfNeeded(records, consumer)
                            .andThen(Single.fromCallable(messages::size));
                });
    }

    /**
     * Poll SQS to process any available messages
     *
     * @return Completable
     */
    public Single<List<Integer>> pollSqs() {
        return Observable.fromIterable(mpfKafkaConsumers)
                .flatMapSingle(this::pollSqs)
                .toList();
    }

    /**
     * Poll SQS with a single consumer.
     *
     * @return Completable
     */
    public Single<List<Integer>> pollSqsOnce() {
        return pollSqs(mpfKafkaConsumers.get(0))
                .flatMap(pollSize -> {
                    if (pollSize >= getMaxNumberSqsMessages()) {
                        return pollSqs().flatMap(newPollSize -> {
                            newPollSize.add(pollSize);
                            return Single.just(newPollSize);
                        });
                    } else {
                        return Single.just(List.of(pollSize));
                    }
                });
    }

    /**
     * Get the max number of messages that can be received in an SQS poll.
     *
     * @return Maximum number of messages that can be received in an SQS poll.
     */
    public int getMaxNumberSqsMessages() {
        int maxPollSqsRecords;
        if (BooleanUtils.isTrue(config.getIsParallelConsumerEnabled())
                && Objects.nonNull(config.getParallelConsumer())) {
            // Try to ensure max queue size won't be exceeded as could result in duplicate processing.
            maxPollSqsRecords = Math.max(1, pipelineManager.getSqsPartitionQueueManager().getMaxQueueSize() / 2);
        } else {
            maxPollSqsRecords = consumerConfig.isBatchProcessingEnabled()
                    ? consumerConfig.getBatchConsumerMaxConcurrentMessages()
                    : consumerConfig.getConsumerMaxPollRecords();
        }
        return Math.min(maxPollSqsRecords, 10);
    }

    /**
     * Determine if messages can be consumed from SQS. False if message consumption should be paused for SQS and Kafka.
     *
     * @return True if messages can be consumed from SQS. False if message consumption should be paused.
     */
    public boolean canConsumeMessagesFromSqs() {
        return activePauseTypes.stream().noneMatch(pt -> pt != PauseType.SQS_POLL);
    }

    /**
     * Get the applicable SQS configuration from the message pipeline depending on whether parallel consumer is enabled
     *
     * @return Applicable SQS configuration for message pipeline
     */
    public MpfSqsConfigurationTypeDefinition getSqsConfig() {
        if (BooleanUtils.isTrue(config.getIsParallelConsumerEnabled())
                && Objects.nonNull(config.getParallelConsumer())) {
            return Optional.ofNullable(config.getParallelConsumer().getMpfSqsConfiguration())
                    .orElse(DEFAULT_MPF_SQS_CONFIGURATION);
        } else {
            return Optional.ofNullable(config.getMpfSqsConfiguration())
                    .orElse(DEFAULT_MPF_SQS_CONFIGURATION);
        }
    }

    /**
     * Start up processing for partition of message received from SQS.
     *
     * @param partition partition seen for SQS message
     */
    public void onPartitionsSeenInSqs(TopicPartition partition) {
        Optional.ofNullable(sqsWorkQueueManager)
                .ifPresent(sqsWorkQueue -> sqsWorkQueue.assignPartitions(Set.of(partition)));
    }

    /**
     * Either send the batch of messages for processing, or alert the pipeline manager of an empty poll response;
     *
     * @param records  List of kafka records pulled from SQS
     * @param consumer  Kafka Consumer
     * @return  Completable
     */
    private Completable processSqsMessagesIfNeeded(List<KafkaConsumerRecord<String, String>> records,
                                                   TLKafkaConsumer consumer) {
        getLogger().trace("processSqsMessagesIfNeeded() " + records.size() + " records at time " + getTimeNow());
        if (records.isEmpty()) {
            return Completable.complete();
        } else {
            return consumer.processSqsMessages(records)
                            .map(processedRecords -> processedRecords.stream().collect(Collectors.partitioningBy(
                                    record -> Arrays.stream(record.getDelegate().record().headers().toArray())
                                            .anyMatch(header -> S3_EXCEPTION_ENCOUNTERED_HEADER.equals(header.key())
                                                    || SQS_PROCESSING_EXCEPTION_ENCOUNTERED_HEADER
                                                    .equals(header.key())))))
                    .flatMapCompletable(map -> {
                        Completable messagesToDelete = mpfSqsClient.deleteSqsMessages(map.get(false));
                        Completable messagesToUpdate = mpfSqsClient.changeMessageVisibilityBatch(map.get(true));
                        return messagesToDelete.mergeWith(messagesToUpdate);
                    });
        }
    }

    /**
     * The method to shut down message pipeline
     *
     * @return Completable
     */
    public Completable shutdown() {
        return stopPolls()
                .timeout(shutdownCheckMaxWaitingTime, TimeUnit.MILLISECONDS)
                .doOnComplete(() -> {
                    getLogger().info("Successfully shutdown the message pipeline.");
                    stopHealthCheckTimer();
                })
                .doOnError(err -> getLogger().error("Fail to shutdown the message pipeline", err));
    }

    private Completable startPolls() {
        return Completable.defer(() -> {
            List<Completable> consumerStarts = mpfKafkaConsumers.stream()
                    .map(consumer -> consumer.startPoll(false))
                    .collect(Collectors.toList());

            return Completable.merge(consumerStarts);
        });
    }

    /**
     * Stop this pipeline's consumers from polling any more messages.
     *
     * @return Completable
     */
    private Completable stopPolls() {
        return Completable.defer(() -> {
            List<Completable> consumerStops = mpfKafkaConsumers.stream()
                    .map(TLKafkaConsumer::stopPoll)
                    .collect(Collectors.toList());

            if (Objects.nonNull(parallelKafkaConsumer)) {
                consumerStops.add(stopParallelConsumer());
            }

            Optional.ofNullable(pipelineManager.getParallelSqsConsumer())
                    .ifPresent(ParallelSqsConsumer::stop);
            Optional.ofNullable(pipelineManager.getSqsPartitionQueueManager())
                    .ifPresent(SqsPartitionQueueManager::onPipelineShutdown);

            return Completable.merge(consumerStops);
        });
    }

    /**
     * Stop the various parallel consumer components.
     *
     * @return Completable
     */
    private Completable stopParallelConsumer() {
        return Completable.fromAction(() -> {
            processingManager.shutdown();
            workQueueManager.clearQueues();
            sqsWorkQueueManager.clearQueues();
            partitionQueueManager.clearQueues();
        })
        .andThen(Completable.defer(offsetManager::shutdown))
        .doOnComplete(() -> getLogger().info("Parallel consumer components successfully shutdown"));
    }

    /**
     * Pauses message consumption on all consumers for a given pause type.
     *
     * @param pauseType Type of the pause to pause for
     * @return Completable
     */
    public Completable pauseAllConsumers(PauseType pauseType) {
        activePauseTypes.add(pauseType);
        areConsumersPaused = true;

        getLogger().info("Paused message consumption for app " + getApplicationName()
                + " due to " + pauseType.name());

        if (Objects.nonNull(workQueueManager)) {
            workQueueManager.pauseWorkQueues();
            if (pauseType != PauseType.SQS_POLL) {
                sqsWorkQueueManager.pauseWorkQueues();
            }
        }

        return Completable.mergeDelayError(mpfKafkaConsumers.stream()
                .map(TLKafkaConsumer::pauseMessageConsumption)
                .collect(Collectors.toList()));
    }

    /**
     * Resumes message consumption on all consumers for a given pause type.
     * If there are other pause types or more than one pause for the given pause type, consumption will not resume yet.
     *
     * @param pauseType Type of the pause to resume from
     * @return Completable
     */
    public Completable resumeAllConsumers(PauseType pauseType) {
        activePauseTypes
                .forEach(pt -> {
                    if (pt == pauseType) {
                        getLogger().info(() -> "Resuming message consumption for app "
                                + pipelineManager.getModuleContext().getApplicationName()
                                + " after pause for " + pauseType.name());
                    }
                });

        clearPauseType(pauseType);
        areConsumersPaused = !activePauseTypes.isEmpty();

        activePauseTypes.forEach(pt -> {
            if (pt != PauseType.HEALTH_CHECK) {
                getLogger().info("Pause for: " + pt + " still active");
            }
        });

        if (Objects.nonNull(sqsWorkQueueManager) && canConsumeMessagesFromSqs()) {
            sqsWorkQueueManager.resumeWorkQueues();
        }

        if (areConsumersPaused) {
            return Completable.complete();
        } else if (Objects.nonNull(workQueueManager)) {
            workQueueManager.resumeWorkQueues();
        }

        return Completable.mergeDelayError(mpfKafkaConsumers.stream()
                .map(TLKafkaConsumer::resumeMessageConsumption)
                .collect(Collectors.toList()));
    }

    /**
     * Clears pause of specific type.
     *
     * @param pauseType PauseType to clear
     */
    public void clearPauseType(PauseType pauseType) {
        activePauseTypes.remove(pauseType);
    }

    /**
     * Checks if message consumption for each consumer is properly resumed, and resumes the consumer if it is not.
     *
     * @return Completable
     */
    private Completable ensureAllConsumersAreResumed() {
        return Completable.mergeDelayError(mpfKafkaConsumers.stream()
                .map(mpfConsumer -> mpfConsumer.isMessageConsumptionPaused()
                        .flatMapCompletable(isMessageConsumptionPaused -> {
                            Completable response = Completable.complete();
                            if (isMessageConsumptionPaused) {
                                getLogger().debug("Message consumer for app " + getApplicationName()
                                        + " should not still be paused. Resuming the consumer.");
                                response = mpfConsumer.resumeMessageConsumption();
                            }
                            return response;
                        })).collect(Collectors.toList()));
    }

    @SuppressWarnings("ResultOfMethodCallIgnored")
    private Completable startHealthCheckTimer() {
        this.healthCheckTimerId = pipelineManager.getVertx()
                .setPeriodic(getHealthCheckFrequency(),
                        id -> checkApplicationHealthCheck()
                                .subscribeOn(Schedulers.io())
                                .subscribe(() -> getLogger().debug(() -> "Successfully checked application health "
                                                + "checks. Consumers are "
                                                + (areConsumersPaused ? "paused" : "running") + ". Health checks are "
                                                + (isHealthy() ? "passing" : "failing")
                                                + ". Pauses are "
                                                + (getBypassHealthCheckConfigValue() ? "bypassed." : "not bypassed")
                                                + " for app " + getApplicationName()),
                                        err -> getLogger().error("Failed to check application health checks for "
                                                        + "whether to pause/resume message consumption for app "
                                                        + getApplicationName(),
                                                err)));
        getLogger().info("Timer to check application health checks [{}] started, with frequency [{}] ms",
                healthCheckTimerId, getHealthCheckFrequency());
        return checkApplicationHealthCheck();
    }

    private void stopHealthCheckTimer() {
        pipelineManager.getVertx().cancelTimer(this.healthCheckTimerId);
        getLogger().info("Timer to check application health checks [{}] stopped", healthCheckTimerId);
    }

    private boolean isHealthy() {
        return ResourceCircuitBreakerMonitor.getInstance().isHealthy() && getApplicationContext().isHealthy();
    }

    private Completable checkApplicationHealthCheck() {
        Completable response = Completable.complete();
        if (isHealthy()) {
            if (areConsumersPaused) {
                response = resumeAllConsumers(PauseType.HEALTH_CHECK);
            } else { // Check if the consumers are still paused when they should be running. If they are, resume them.
                response = ensureAllConsumersAreResumed();
            }
        } else if (!getBypassHealthCheckConfigValue()) {
            if (!areConsumersPaused) {
                response = pauseAllConsumers(PauseType.HEALTH_CHECK);
            }
        } else {
            getLogger().info("Health check is failing, but message processing pause is bypassed");
            if (areConsumersPaused) {
                response = resumeAllConsumers(PauseType.HEALTH_CHECK);
            } else { // Check if the consumers are still paused when they should be running. If they are, resume them.
                response = ensureAllConsumersAreResumed();
            }
        }
        return response;
    }

    private boolean getBypassHealthCheckConfigValue() {
        return (boolean) getModuleContext().getConfigMap()
                .getOrDefault(BYPASS_HEALTH_CHECK_PAUSE_CONFIG_KEY, BYPASS_HEALTH_CHECK_PAUSE_DEFAULT);
    }

    public String getName() {
        return name;
    }


    public ActionFetchAppMessageInfoMessagePipelineTypeDef getConfig() {
        return config;
    }

    public MPFKafkaConfig getMpfKafkaConfig() {
        return consumerConfig;
    }

    /**
     * Get the max wait cycles. This will either come from the pipeline configuration if parallel consumer is enabled,
     * the mpf configuration settings inside the module context, or a default value of 4 will be used.
     *
     * @return The max number of cycles to wait when memory throttling for the app.
     */
    public int getMaxWaitCycles() {
        if (BooleanUtils.isTrue(config.getIsParallelConsumerEnabled())) {
            return Optional.ofNullable(config.getParallelConsumer()).map(ParallelConsumer::getMaxWaitCycles)
                    .orElse(DEFAULT_MAX_WAIT_CYCLES);
        } else {
            return Optional.ofNullable(pipelineManager.getModuleContext().getKernelConfiguration())
                    .map(KernelConfigurationSettingsTypeDefinition::getMpfConfigurationSetting)
                    .map(MpfConfigurationSettingTypeDefinition::getMaxWaitCycles)
                    .orElse(DEFAULT_MAX_WAIT_CYCLES);
        }
    }

    /**
     * Get the TlMessagePipelineManager that owns this pipeline.
     *
     * @return TLMessagePipelineManager
     */
    public TLMessagePipelineManager getPipelineManager() {
        return this.pipelineManager;
    }

    /**
     * Return the set of opted out partition groups for a particular topic. If the set is empty, the entire topic is
     * opted out of throttling.
     *
     * @param topic Topic to get opted out groups for.
     * @return Optional Set of Strings containing opted out partition groups
     */
    public Optional<Set<String>> getPartitionGroupOptOutsForTopic(String topic) {
        return Optional.ofNullable(throttlingOptOuts.get(topic));
    }

    /**
     * Clears out any deployment pauses from the constructor.
     * ONLY FOR USE IN UNIT TESTS.
     */
    void clearDeploymentPause() {
        activePauseTypes.remove(PauseType.DEPLOYMENT);
        activePauseTypes.remove(PauseType.SQS_POLL);
        areConsumersPaused = !activePauseTypes.isEmpty();
    }

    public enum PauseType {
        HEALTH_CHECK,
        DEPLOYMENT,
        SQS_POLL,
        BATCH_PROCESSING_BACKPRESSURE
    }
}
