/*
 *  Copyright (C) 2024. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.MpfConfigurationSettingTypeDefinition;
import com.tracelink.dnp.sdk.TLLauncher;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.worldview.common.MPFBatchMetricRegistry;
import com.tracelink.dnp.sdk.exceptions.MPFMaxWaitCyclesExceededException;
import com.tracelink.dnp.sdk.exceptions.MPFMessageTooLargeException;
import com.tracelink.dnp.sdk.exceptions.MPFReBalancingInProgressException;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.kafka.client.config.TLKafkaConsumerConfig;
import com.tracelink.wv.utils.common.util.Guid;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.ConcurrentHashSet;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.common.errors.RebalanceInProgressException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.S3_EXCEPTION_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.SQS_PROCESSING_EXCEPTION_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.SQS_THROTTLING_ERROR_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.censorSensitiveData;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.COMMIT_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.CONSUMER_RESTART_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.KAFKA_OFFSET_REQUEST_LATENCY_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CONSUMER_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CONSUMER_PARTITION_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CONSUMER_POSITION_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_FILE_SIZE_SUMMARY;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_IDLE_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_OVER_MEMORY_LIMIT_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_NUMBER_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PROCESS_LATENCY_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_S3_THROTTLING_ERROR_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_TOPIC_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_WAIT_CYCLE_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_WAIT_CYCLE_EXCEEDED_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.POLL_COMPLETION_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInCompletable;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInSingle;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MAX_MESSAGE_PROCESSING_TIME_IN_MINS_DEFAULT;
import static java.lang.Boolean.TRUE;

/**
 * MPF Kafka Consumer. Contains all generic kafka consumer operations.
 * All business logic will be found in MPF Controller class.
 */
public class MPFKafkaConsumer implements TLKafkaConsumer {

    private final TLMessagePipeline messagePipeline;
    protected static final int MAX_PROCESSING_TIME_BUFFER = 60000;

    private final MPFKafkaConfig config;
    private String consumerClientId;
    private String consumerBatchId;
    private KafkaConsumer<String, String> kafkaConsumer;
    private OffsetTracker offsetTracker;
    private volatile long lastPollTimeEpochMs;
    private volatile boolean shuttingDown = false;
    private final AtomicBoolean isConsumerClosed = new AtomicBoolean(true);
    private AtomicReference<Timer.Sample> commitTimerReference = new AtomicReference<>();
    private Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable;
    private final ConcurrentMap<TopicPartition, Long> partitionOffsetMapForResume;

    private final Timer messageProcessingTimer;
    private final Timer kafkaOffsetMetricTimer;
    private final Timer commitTimer;
    private final Timer pollCompletionTimer;

    // Describes whether the consumer is paused due to health check or deployment.
    // Does not include pause for processing or backpressure.
    private final AtomicBoolean isConsumerPaused = new AtomicBoolean(false);
    private final AtomicBoolean isSeekNeededForResume = new AtomicBoolean(false);

    private final AtomicInteger activePausesOrResumes = new AtomicInteger(0);
    private final AtomicInteger isProcessing = new AtomicInteger(0);
    private final AtomicBoolean isOuterBatchPollComplete = new AtomicBoolean(false);
    private long pollWhileConsumerIsPausedTimerId;
    private long healthCheckTimerId;
    private final long healthCheckPollIntervalMs;
    private final long healthCheckFailureThresholdMs;
    private long numConsecutiveHealthCheckFailures;
    private final MPFController mpfController;
    private static final int MS_PER_MIN = 60 * 1000;
    private static final int DEFAULT_MAX_WAIT_CYCLES = 4;
    static final int HEALTH_CHECK_FAILURE_COUNT_LIVENESS_THRESHOLD = 5;
    private final MPFBatchMetricRegistry mpfMetricRegistry;
    private final DefaultMetricRegistry defaultMetricRegistry;
    protected final ContextLogger contextLogger;
    private final Counter waitCycleCounter;
    private final Counter maxWaitCyclesExceededCounter;
    private final Counter messageTooBigForMemoryAllocationCounter;
    private final Counter healthCheckFailureCounter;
    private final Counter s3ThrottlingExceptionCounter;
    private final Counter consumerRestartCounter;
    private final Map<String, DistributionSummary> distributionSummaryByTopics = new HashMap<>();
    private final Map<String, Set<Integer>> assignedPartitions = new ConcurrentHashMap<>();
    public static final String MPF_CONSUMER_HEALTH_CHECK_FAILURE_COUNT = "mpf.consumer.health.check.failure";
    public static final String CONSUMER_CLIENT_ID_KEY = "client.id";
    public static final String CONSUMER_BATCH_ID_KEY = "client.batch.id";
    public static final String KAFKA_CONSUMER_RE_BALANCING_WARNING_LOG = "Messages were polled after the consumer "
            + "started re-balancing. This might cause messages to fail to commit.";
    public static final String MPF_CONSUMER_SESSION_TIMEOUT_MS = "mpfConsumerSessionTimeoutMs";
    private static final int DEFAULT_SESSION_TIMEOUT_MS = 45000;
    private final Optional<String> assignedTopic;

    /**
     * Construct new TLKafkaConsumer instance.
     *
     * @param messagePipeline        Pipeline to which the consumer belongs
     * @param config                 MPFConsumerConfig
     * @param mpfController          MPFController instance
     * @param consumerPosition       Position of consumer among all consumers owned by the pipeline
     * @return New TLKafkaConsumer
     */
    public static TLKafkaConsumer createConsumer(TLMessagePipeline messagePipeline,
                                                 MPFKafkaConfig config,
                                                 MPFController mpfController,
                                                 int consumerPosition) {
        MPFKafkaConsumer consumer = new MPFKafkaConsumer(messagePipeline, config, mpfController, consumerPosition,
                null);
        return CircuitBreakerProxy.newProxyInstance(consumer, TLKafkaConsumer.class, "kafka.consumer");
    }

    /**
     * Construct new TLKafkaConsumer instance with a single topic to poll.
     *
     * @param messagePipeline        Pipeline to which the consumer belongs
     * @param config                 MPFConsumerConfig
     * @param mpfController          MPFController instance
     * @param consumerPosition       Position of consumer among all consumers owned by the pipeline
     * @param topic                  Single topic for consumer to poll
     * @return New TLKafkaConsumer
     */
    public static TLKafkaConsumer createConsumer(TLMessagePipeline messagePipeline,
                                                 MPFKafkaConfig config,
                                                 MPFController mpfController,
                                                 int consumerPosition,
                                                 String topic) {
        MPFKafkaConsumer consumer = new MPFKafkaConsumer(messagePipeline, config, mpfController, consumerPosition,
                topic);
        return CircuitBreakerProxy.newProxyInstance(consumer, TLKafkaConsumer.class, "kafka.consumer");
    }

    /**
     * Constructor for MPFKafkaConsumer.
     *
     * @param messagePipeline        Pipeline to which the consumer belongs
     * @param config                 MPFConsumerConfig
     * @param mpfController          MPFController instance
     * @param consumerPosition       Position of consumer among all consumers owned by the pipeline
     * @param assignedTopic          single topic for the consumer to poll, if configured
     */
    MPFKafkaConsumer(TLMessagePipeline messagePipeline, MPFKafkaConfig config, MPFController mpfController,
                     int consumerPosition, String assignedTopic) {
        this.assignedTopic = Optional.ofNullable(assignedTopic);
        this.messagePipeline = messagePipeline;
        this.contextLogger = messagePipeline.getPipelineManager().getContextLogger().createChildLogger();
        this.config = config;
        this.mpfController = mpfController;
        if (this.assignedTopic.isPresent()) {
            this.consumerClientId = messagePipeline.getName() + "-" + assignedTopic + "-" + consumerPosition;
        } else {
            this.consumerClientId = messagePipeline.getName() + "-" + consumerPosition;
        }
        this.mpfMetricRegistry = new MPFBatchMetricRegistry(MPFKafkaConsumer.class,
                messagePipeline.getPipelineManager().getModuleContext());
        defaultMetricRegistry = DefaultMetricRegistry.instance(messagePipeline.getPipelineManager().getModuleContext());
        messageProcessingTimer = defaultMetricRegistry.timer(MPFKafkaConsumer.class, MESSAGE_PROCESS_LATENCY_TIMER);
        kafkaOffsetMetricTimer = defaultMetricRegistry.timer(MPFKafkaConsumer.class,
                KAFKA_OFFSET_REQUEST_LATENCY_TIMER);
        commitTimer = defaultMetricRegistry.timer(MPFKafkaConsumer.class, COMMIT_TIMER,
                List.of(Pair.of(MESSAGE_CONSUMER_GROUP_NAME_TAG, config.getConsumerGroupName())));
        pollCompletionTimer = defaultMetricRegistry.timer(MPFKafkaConsumer.class, POLL_COMPLETION_TIMER,
                List.of(Pair.of(MESSAGE_CONSUMER_GROUP_NAME_TAG, config.getConsumerGroupName()),
                        Pair.of(MESSAGE_CONSUMER_POSITION_TAG, String.valueOf(consumerPosition))));
        waitCycleCounter = defaultMetricRegistry.counter(MPFKafkaConsumer.class, MESSAGE_WAIT_CYCLE_COUNTER);
        maxWaitCyclesExceededCounter = defaultMetricRegistry.counter(MPFKafkaConsumer.class,
                MESSAGE_WAIT_CYCLE_EXCEEDED_COUNTER);
        messageTooBigForMemoryAllocationCounter = defaultMetricRegistry.counter(MPFKafkaConsumer.class,
                MESSAGE_OVER_MEMORY_LIMIT_COUNTER);
        this.healthCheckPollIntervalMs = (long) config.getMaxMessageProcessingTimeInMins() * 60 * 500;
        this.healthCheckFailureThresholdMs = healthCheckPollIntervalMs * 3;
        this.numConsecutiveHealthCheckFailures = 0;
        this.healthCheckFailureCounter = defaultMetricRegistry.counter(MPFKafkaConsumer.class,
                MPF_CONSUMER_HEALTH_CHECK_FAILURE_COUNT);
        this.s3ThrottlingExceptionCounter = defaultMetricRegistry.counter(this.getClass(),
                MESSAGE_S3_THROTTLING_ERROR_COUNTER);
        this.consumerRestartCounter = defaultMetricRegistry.counter(MPFKafkaConsumer.class, CONSUMER_RESTART_COUNTER);
        this.consumerRestartCounter.increment(0.0);
        this.partitionOffsetMapForResume = new ConcurrentHashMap<>();

        double maxMemory = MPFMessagePipelineManagerRegistry.getInstance().getMaxConfiguredMemory();
        for (String kafkaTopic : config.getTopicsToPoll()) {
            distributionSummaryByTopics.put(kafkaTopic,
                    defaultMetricRegistry.summary(MPFKafkaConsumer.class.getName(), MESSAGE_FILE_SIZE_SUMMARY,
                            maxMemory, true, List.of(Pair.of(MESSAGE_TOPIC_NAME_TAG, kafkaTopic))));
        }
        initializeOffsetTracker();
    }

    private void initializeOffsetTracker() {
        if (config.isBatchProcessingEnabled()) {
            contextLogger.debug("MPF_BATCH: Initializing OffsetTracker");
            this.offsetTracker = new OffsetTracker(this, contextLogger, messagePipeline);
        }
    }

    /**
     * The method to initialize the MPFConsumer
     *
     * @return Completable
     */
    @Override
    public Completable init() {
        return MPFConfigRetriever.getInstance()
                .getKafkaBootstrapServerAddress()
                .doOnError(err -> contextLogger.error("Fail to get bootstrap address", err))
                .flatMapCompletable(this::createKafkaConsumer);
    }

    /**
     * Get the actual maxPollInterval that will be set on the consumer. A buffer is added to the actual value set on the
     * messagePipeline so when a timeout occurs the record can still be committed.
     *
     * @return Int max poll interval with buffer
     */
    private int getMaxPollIntervalWithBuffer() {
        int maxPollInterval = (config.getMaxMessageProcessingTimeInMins() > 0
                ? config.getMaxMessageProcessingTimeInMins()
                : MAX_MESSAGE_PROCESSING_TIME_IN_MINS_DEFAULT) * MS_PER_MIN;
        return maxPollInterval + MAX_PROCESSING_TIME_BUFFER;
    }

    /**
     * Create kafka consumer.
     *
     * @param bootstrapServerAddress bootstrap server address
     * @return completable
     */
    private Completable createKafkaConsumer(String bootstrapServerAddress) {
        return Single.fromCallable(() -> {
            partitionOffsetMapForResume.clear();
            this.contextLogger.addBusinessContext(CONSUMER_CLIENT_ID_KEY, consumerClientId);

            TLKafkaConsumerConfig kafkaConsumerConfig = TLKafkaConsumerConfig.builder()
                    .withBootstrapServers(bootstrapServerAddress)
                    .withEnableAutoCommit(false)
                    .withGroupId(config.getConsumerGroupName())
                    .withIsLocal(PropertiesUtils.isLocal())
                    .withIsolationLevel(TLKafkaConsumerConfig.TLKafkaConsumerIsolationLevel.READ_COMMITTED)
                    //TODO Enable this once field is added in TLKafkaConsumerConfig
                    //.withConsumerMaxPollRecords(config.getConsumerMaxPollRecords())
                    .withMaxPollIntervalMs(getMaxPollIntervalWithBuffer())
                    .withSessionTimeoutMs(MapUtils.getInteger(messagePipeline.getPipelineManager().getModuleContext()
                            .getConfigMap(), MPF_CONSUMER_SESSION_TIMEOUT_MS, DEFAULT_SESSION_TIMEOUT_MS))
                    .withPartitionAssignmentStrategy(CooperativeStickyAssignor.class.getCanonicalName())
                    .build();

            Map<String, String> consumerConfigs = kafkaConsumerConfig.toMap();

            //TODO TLNK-56780 Replace this with a field in TLKafkaConsumerConfig
            int maxPollRecords = config.isBatchProcessingEnabled()
                    ? config.getBatchConsumerMaxPollRecords() : config.getConsumerMaxPollRecords();
            consumerConfigs.put("max.poll.records", String.valueOf(maxPollRecords));
            consumerConfigs.put(CONSUMER_CLIENT_ID_KEY, consumerClientId);

            kafkaConsumer = KafkaConsumer.create(messagePipeline.getPipelineManager().getVertx(), consumerConfigs);
            isConsumerClosed.set(false);
            activePausesOrResumes.set(0);
            if (isConsumerPaused.get()) {
                kafkaConsumer.pause();
                contextLogger.debug(() -> "Kafka consumer paused on init for either a health check or deployment.");
            }

            kafkaConsumer.partitionsRevokedHandler(this::revokePartitions);
            kafkaConsumer.partitionsAssignedHandler(this::assignPartitions);

            pollWhileConsumerIsPausedTimerId = messagePipeline.getPipelineManager().getVertx()
                    .setPeriodic(kafkaConsumerConfig.getMaxPollIntervalMs() / 2, (id) ->
                            pollWhilePaused().subscribeOn(Schedulers.io()).subscribe());

            return kafkaConsumer;
        }).flatMapCompletable(consumer ->
                consumer.rxSubscribe(assignedTopic.map(Set::of).orElseGet(config::getTopicsToPoll))
                        .andThen(Completable.defer(() -> {
                            consumerRecordObservable = kafkaConsumer.toObservable();
                            return Completable.complete();
                        }))
                        .doOnComplete(() -> contextLogger.debug("Successfully Subscribe topics: {}",
                                config.getTopicsToPoll()))
                        .doOnError(err -> contextLogger.error("Fail to create kafka consumer", err)));
    }

    /**
     * Revoke the supplied set of partitions from the consumer
     *
     * @param revokedPartitions Partitions to revoke
     */
    private void revokePartitions(Set<TopicPartition> revokedPartitions) {
        revokedPartitions.forEach(topicPartition -> {
            if (assignedPartitions.containsKey(topicPartition.getTopic())) {
                contextLogger.info("Revoking {} for consumer {}", topicPartition.toString(), consumerClientId);
                assignedPartitions.get(topicPartition.getTopic()).remove(topicPartition.getPartition());
            }
        });
    }

    /**
     * Assigns the supplied set of partitions to the consumer
     *
     * @param newlyAssignedPartitions Partitions to assign
     */
    private void assignPartitions(Set<TopicPartition> newlyAssignedPartitions) {
        newlyAssignedPartitions.forEach(topicPartition -> {
            contextLogger.info("Assigning {} for consumer {}", topicPartition.toString(), consumerClientId);
            assignedPartitions.computeIfAbsent(topicPartition.getTopic(), topic -> new ConcurrentHashSet<>())
                    .add(topicPartition.getPartition());
        });
    }

    /**
     * Poll the kafka consumer while paused for any reason other than processing to keep the consumer alive.
     *
     * @return Completable
     */
    private Completable pollWhilePaused() {
        return Single.fromCallable(() -> {
            contextLogger.debug(() -> "Check condition for zero polling:"
                    + ", isConsumerPaused: " + isConsumerPaused.get()
                    + ", isProcessing: " + isProcessing());
            return activePausesOrResumes.get() == 0 && (isConsumerPaused.get() && !isProcessing());
        }).flatMapCompletable(shouldPoll -> {
            if (shouldPoll) {
                return kafkaConsumer.rxPoll(Duration.ZERO)
                        .observeOn(Schedulers.io())
                        .doOnError(err -> contextLogger.error("Failed to poll kafka to keep the consumer alive "
                                + " while it is paused.", err))
                        .doOnSuccess(records -> contextLogger.debug(() -> "Polling while paused to prevent consumer "
                                + "poll timeout expiration returned " + records.size() + " records"))
                        .ignoreElement();
            }
            return Completable.complete();
        });
    }

    /**
     * The method to start poll.
     * <p>
     * If the app is running locally or the app has finished starting up, start the polling immediately.
     * Otherwise, they will be started when the app is resumed after deployment is complete.
     *
     * @param isAppStarted True if the app is finished starting up, otherwise false.
     * @return Completable
     */
    @Override
    public Completable startPoll(boolean isAppStarted) {
        return Single.fromCallable(() -> isAppStarted || PropertiesUtils.isLocal())
                .flatMapCompletable(doInit -> doInit ? initAndPoll() : Completable.complete())
                .doOnComplete(() -> {
                    if (!isAppStarted) {
                        // Start health check timer after a delay to allow consumer to be created
                        messagePipeline.getPipelineManager().getVertx()
                                .setTimer(healthCheckPollIntervalMs * 2, timerId ->
                                        this.healthCheckTimerId = messagePipeline.getPipelineManager().getVertx()
                                                .setPeriodic(healthCheckPollIntervalMs, id ->
                                                        checkConsumerPollingHealth()
                                                                .subscribeOn(Schedulers.io()).subscribe()));
                    }
                });
    }

    private Completable initAndPoll() {
        return init().doOnComplete(() -> poll().subscribe(() -> {
            contextLogger.info("MPF consumer polling has completed. The consumer is {}"
                    + "shutting down", shuttingDown ? "" : "not ");
            if (shuttingDown) {
                stop().subscribe();
            }
        }))
        .doOnError(err -> contextLogger.error("Failed to initialize MPFKafkaConsumer", err))
        .doOnComplete(() -> contextLogger.info("Successfully initialized MPFKafkaConsumer"));
    }

    /**
     * Checks that the polling loop has executed within the past 1.5 max processing time.
     * If the consumer has not polled within that time, the consumer is recreated.
     * If the consumer continues to not poll after re-creating the consumer 5 times, then liveness is set to false
     * because it is likely that a pod restart is needed to resume message consumption at that point.
     *
     * @return Completable
     */
    private Completable checkConsumerPollingHealth() {
        if (shuttingDown || isPodShuttingDown()
                || (messagePipeline.getPipelineManager().isPausedForStartup() && !PropertiesUtils.isLocal())
                || (messagePipeline.getPipelineManager().isPausedForSqsProcessing() && !PropertiesUtils.isLocal())) {
            return Completable.complete();
        }
        if (kafkaConsumer == null && !messagePipeline.getPipelineManager().isPausedForStartup()
                && !messagePipeline.getPipelineManager().isPausedForSqsProcessing()) {
            healthCheckFailureCounter.increment();
            numConsecutiveHealthCheckFailures++;
            contextLogger.warn("Kafka consumer is null. This MPF consumer has failed its"
                            + " health check {} times in a row. Recreating the kafka consumer.",
                    numConsecutiveHealthCheckFailures);
            return startPoll(true);
        }
        long timeSinceLastPollMs = MessageUtils.getTimeNow() - lastPollTimeEpochMs;
        if (timeSinceLastPollMs >= healthCheckFailureThresholdMs) {
            healthCheckFailureCounter.increment();
            numConsecutiveHealthCheckFailures++;
            contextLogger.warn("Kafka consumer has not polled kafka in {} ms. This MPF consumer has failed its"
                            + " health check {} times in a row. Restarting the kafka consumer.",
                    timeSinceLastPollMs, numConsecutiveHealthCheckFailures);
            if (numConsecutiveHealthCheckFailures > HEALTH_CHECK_FAILURE_COUNT_LIVENESS_THRESHOLD) {
                contextLogger.error("This MPF consumer has failed its health check more than {} times in a row. "
                                + "Restarting the kafka consumer by setting liveness to false.",
                        HEALTH_CHECK_FAILURE_COUNT_LIVENESS_THRESHOLD);
                messagePipeline.getPipelineManager().getVertx().cancelTimer(healthCheckTimerId);
                LivenessManager.getInstance().setAliveStatusFalse("Message consumer has failed health check "
                        + numConsecutiveHealthCheckFailures + " times in a row.");
            } else {
                return closeKafkaConsumer()
                        .doOnSuccess(wasConsumerClosed -> {
                            if (!wasConsumerClosed) {
                                contextLogger.warn("Kafka consumer was already closed, but a new consumer will "
                                        + "still be created because the consumer's health check failed.");
                            }
                        })
                        .ignoreElement()
                        .onErrorComplete()
                        .andThen(Completable.defer(this::recreateKafkaConsumer))
                        .onErrorComplete();
            }
        } else {
            numConsecutiveHealthCheckFailures = 0;
        }
        return Completable.complete();
    }

    /**
     * Determine if the pod is in the process of shutting down.
     *
     * @return True if the pod is shutting down. False if it is not shutting down.
     */
    private boolean isPodShuttingDown() {
        return TLLauncher.isShutdownInProgress() || !LivenessManager.getInstance().getLivenessStatus().getIsAlive();
    }

    /**
     * The method to stop poll.
     *
     * @return Completable
     */
    @Override
    public Completable stopPoll() {
        return Completable.fromRunnable(() -> {
            messagePipeline.getPipelineManager().getVertx().cancelTimer(healthCheckTimerId);
            messagePipeline.getPipelineManager().getVertx().cancelTimer(pollWhileConsumerIsPausedTimerId);
            shuttingDown = true;
            Optional.ofNullable(offsetTracker).ifPresent(OffsetTracker::disableTimeBasedBatching);
        }).andThen(Completable.defer(() -> {
            if (isPodShuttingDown() || !isProcessing()) {
                return stop();
            }
            return Completable.complete();
        }));
    }

    /**
     * Stops polling and closes the consumer.
     *
     * @return Completable
     */
    private Completable stop() {
        if (isConsumerClosed.compareAndSet(false, true)) {
            return kafkaConsumer.rxClose()
                    .doOnComplete(() -> contextLogger.info("MPFKafkaConsumer closed successfully"))
                    .doOnError(err -> contextLogger.error("MPFKafkaConsumer failed to close", err))
                    .doOnComplete(() -> Optional.ofNullable(offsetTracker)
                            .ifPresent(OffsetTracker::disableTimeBasedBatching));
        }
        return Completable.complete();
    }

    /**
     * Checks whether polling is shutting down for this MPFConsumer.
     *
     * @return true if shutting down, false otherwise.
     */
    @Override
    public boolean isShuttingDown() {
        return shuttingDown;
    }

    /**
     * Starts polling con the consumer.
     *
     * @return observable disposable
     */
    private Completable poll() {
        if (isBatchProcessing()) {
            return pollWithBatchProcessing();
        } else {
            return pollWithoutBatchProcessing();
        }
    }

    private boolean isBatchProcessing() {
        boolean isBatchProcessing = config.isBatchProcessingEnabled();

        contextLogger.debug("MPF_BATCH: isBatchProcessing: {}", isBatchProcessing);

        return isBatchProcessing;
    }

    private Completable pollWithoutBatchProcessing() {
        return consumerRecordObservable
                .buffer(config.getConsumerPollIntervalMs(),
                        TimeUnit.MILLISECONDS, Schedulers.io(),
                        config.getConsumerMaxPollRecords())
                .takeUntil(ign -> shuttingDown)
                .map(this::filterForPartitionAssignment)
                .filter(this::shouldProcessRecords)
                .doOnNext(records -> pausePartitions())
                .concatMapCompletable(records -> {
                    this.consumerBatchId = messagePipeline.getName() + "-batch-" + DnpUtils.uuid();
                    this.contextLogger.addBusinessContext(CONSUMER_BATCH_ID_KEY, consumerBatchId);
                    return Observable.fromIterable(records)
                            .flatMapSingle(record -> decodeMessageAndCreateAdapter(record)
                                    .map(adapter -> Pair.of(record, adapter)))
                            .toList()
                            .flatMap(this::processPoll)
                            .flatMap(processedRecords -> sendMessagesToSqs(processedRecords)
                                    .andThen(Single.defer(() -> Single.just(processedRecords))))
                            .flatMapCompletable(this::consumerCommit)
                            .doOnComplete(() -> contextLogger.info("Successfully processed and committed {} records",
                                    records.size()))
                            .onErrorResumeNext(err -> resumePartitions()
                                    .onErrorComplete()
                                    .andThen(Completable.defer(() -> Completable.error(err))))
                            .andThen(Completable.defer(this::resumePartitions));
                })
                .onErrorResumeNext(th -> {
                    contextLogger.warn("Error encountered while consuming messages", th);
                    isProcessing.set(0);
                    if (th instanceof MPFReBalancingInProgressException || th instanceof RebalanceInProgressException) {
                        poll().subscribeOn(Schedulers.io()).subscribe();
                        return Completable.complete();
                    }
                    return handleConsumerPollingError();
                });
    }

    private Completable pollWithBatchProcessing() {
        return consumerRecordObservable
                .buffer(config.getConsumerPollIntervalMs(),
                        TimeUnit.MILLISECONDS, Schedulers.io(),
                        config.getBatchConsumerMaxPollRecords())
                .takeUntil(ign -> shuttingDown)
                .map(this::filterForPartitionAssignment)
                .filter(this::shouldProcessRecords)
                .doOnNext(records -> pausePartitions())
                .concatMapCompletable(recordsPolled -> {
                    this.consumerBatchId = messagePipeline.getName() + "-batch-" + DnpUtils.uuid();
                    this.contextLogger.addBusinessContext(CONSUMER_BATCH_ID_KEY, consumerBatchId);
                    return Observable.fromIterable(recordsPolled)
                            .buffer(config.getConsumerPollIntervalMs(),
                                    TimeUnit.MILLISECONDS, Schedulers.io(),
                                    config.getBatchConsumerMaxConcurrentMessages())
                            .filter(CollectionUtils::isNotEmpty)
                            .concatMapCompletable(records -> Observable.fromIterable(records)
                                    .concatMapSingle(record ->
                                            wrapInMetricsSingle(offsetTracker.appendRecord(record), "append.record"))
                                    .flatMapSingle(record -> decodeMessageAndCreateAdapter(record)
                                            .map(adapter -> Pair.of(record, adapter)))
                                    .toList()
                                    .flatMap(this::processPoll)
                                    .flatMapCompletable(this::sendMessagesToSqs))
                            .doOnEvent(err -> isOuterBatchPollComplete.set(true))
                            .andThen(Completable.defer(() ->
                                    offsetTracker.executePreCommitHookAndCommitRecords(Guid.type1(), true)));
                })
                .onErrorResumeNext(th -> {
                    contextLogger.warn("Error encountered while consuming messages", th);
                    isProcessing.set(0);
                    if (th instanceof MPFReBalancingInProgressException || th instanceof RebalanceInProgressException) {
                        poll().subscribeOn(Schedulers.io()).subscribe();
                        return Completable.complete();
                    }
                    return handleConsumerPollingError();
                });

    }

    /**
     * Filter out any records that are from partitions that have been revoked from this consumer.
     *
     * @param records List of records
     * @return Filtered list of records
     */
    private List<KafkaConsumerRecord<String, String>> filterForPartitionAssignment(
            List<KafkaConsumerRecord<String, String>> records) {
        return records.stream()
                .filter(this::isPartitionAssignedForRecord)
                .collect(Collectors.toList());
    }

    /**
     * Determine if the consumer is still assigned the partition for a record.
     *
     * @param record KafkaConsumerRecord
     * @return True if the partition is still assigned, false otherwise
     */
    private boolean isPartitionAssignedForRecord(KafkaConsumerRecord<String, String> record) {
        Set<Integer> partitions = assignedPartitions.get(record.topic());
        return Objects.nonNull(partitions) && partitions.contains(record.partition());
    }

    /**
     * Send messages that failed to process due to s3 throttling to SQS for backoff and retry.
     *
     * @param processedRecords List of message consumer records that were processed
     * @return Completable
     */
    private Completable sendMessagesToSqs(
            List<KafkaConsumerRecord<String, String>> processedRecords) {
        List<KafkaConsumerRecord<String, String>> messagesToSendToSqs = processedRecords.stream()
                .filter(record -> doesConsumerRecordContainHeader(record, S3_EXCEPTION_ENCOUNTERED_HEADER))
                .collect(Collectors.toList());
        if (CollectionUtils.isEmpty(messagesToSendToSqs)) {
            return Completable.complete();
        }
        return messagePipeline.getPipelineManager().handleSqsRateLimitError(messagesToSendToSqs)
                .andThen(Completable.defer(() -> postProcessFailedMessages(messagesToSendToSqs)));
    }

    /**
     * Post process the messages that failed with s3 throttling error and were sent to SQS.
     * Post processing only used for consumers with batch processing enabled.
     *
     * @param failedMessages List of messages that failed with s3 throttling exception and were sent to SQS
     * @return Completable once batch post processing has completed for each message
     */
    private Completable postProcessFailedMessages(List<KafkaConsumerRecord<String, String>> failedMessages) {
        if (!config.isBatchProcessingEnabled()) {
            return Completable.complete();
        }
        return Observable.fromIterable(failedMessages)
                .flatMapCompletable(record -> offsetTracker.setHandlers(record, Map.of())
                        .flatMapCompletable(procAndPayload ->
                                mpfController.wrapInMetricsCompletable(offsetTracker
                                                .postMessageProcessing(record, true),
                                        "message.post.process")));
    }

    /**
     * Processes messages polled from sqs
     *
     * @param mpfSqsMessages message details to send
     * @return Single list of processed records that can be updated in/deleted from SQS.
     */
    @Override
    public Single<List<KafkaConsumerRecord<String, String>>> processSqsMessages(
            List<KafkaConsumerRecord<String, String>> mpfSqsMessages) {
        return Single.fromCallable(config::isBatchProcessingEnabled)
                .flatMap(isBatchProcessingEnabled -> {
                    contextLogger.debug("Processing SQS messages");
                    if (isBatchProcessingEnabled) {
                        return batchProcessSqsMessage(mpfSqsMessages);
                    }
                    return Observable.fromIterable(mpfSqsMessages)
                            .flatMapSingle(record -> decodeMessageAndCreateAdapter(record)
                                    .map(adapter -> Pair.of(record, adapter)))
                            .toList()
                            .flatMap(this::processPoll);
                })
                .onErrorResumeNext(err -> {
                    if (err instanceof MPFMessageTooLargeException
                            || err instanceof MPFMaxWaitCyclesExceededException) {
                        contextLogger.error("SQS Message Processing Error, sending batch to SQS DLQ", err);
                        mpfSqsMessages.forEach(sqsMessage -> sqsMessage.getDelegate().record().headers()
                                .add(SQS_THROTTLING_ERROR_ENCOUNTERED_HEADER, TRUE.toString()
                                        .getBytes(StandardCharsets.UTF_8)));
                        return messagePipeline.getPipelineManager().getMpfSqsClient()
                                .sendMessageBatchToSqs(mpfSqsMessages, true)
                                .andThen(Single.defer(() -> Single.fromCallable(() ->
                                        // When batch processing is enabled, delete at batch level
                                        config.isBatchProcessingEnabled() ? List.of() : mpfSqsMessages)));
                    } else {
                        contextLogger.error("SQS Message Processing Error, updating message visibility", err);
                        return Observable.fromIterable(mpfSqsMessages)
                                .map(record -> {
                                    record.getDelegate().record().headers()
                                            .add(SQS_PROCESSING_EXCEPTION_ENCOUNTERED_HEADER, TRUE.toString()
                                                    .getBytes(StandardCharsets.UTF_8));
                                    return record;
                                }).toList();
                    }
                });
    }

    /**
     * Batch processes messages polled from SQS
     *
     * @param mpfSqsMessages message records to process from SQS.
     * @return Single list of processed records that failed with a s3 throttling exception.
     */
    private Single<List<KafkaConsumerRecord<String, String>>> batchProcessSqsMessage(
            List<KafkaConsumerRecord<String, String>> mpfSqsMessages) {
        return Observable.fromIterable(mpfSqsMessages)
                .concatMapSingle(record -> wrapInMetricsSingle(offsetTracker.appendRecord(record), "append.record"))
                .flatMapSingle(record -> decodeMessageAndCreateAdapter(record)
                        .map(adapter -> Pair.of(record, adapter)))
                .toList()
                .flatMap(this::processPoll)
                .flatMap(records -> Single.fromCallable(() -> records.stream()
                                // successful records will be deleted in batch after preCommitHook
                                .filter(record ->
                                        doesConsumerRecordContainHeader(record, S3_EXCEPTION_ENCOUNTERED_HEADER))
                                .collect(Collectors.toList()))
                        .flatMap(failedRecords -> postProcessFailedMessages(failedRecords)
                                .andThen(Single.defer(() -> Single.just(failedRecords)))))
                .onErrorResumeNext(err -> {
                    contextLogger.error("Error encountered while processing messages from SQS", err);
                    return postProcessFailedMessages(mpfSqsMessages)
                            .andThen(Single.defer(() -> Single.error(err)));
                });
    }

    /**
     * Check if the delegate of the kafka consumer record contains a header with the given key.
     *
     * @param record    Record to check
     * @param headerKey Header key to look for
     * @return True if record has a header with the given headerKey. False otherwise
     */
    protected static boolean doesConsumerRecordContainHeader(KafkaConsumerRecord<String, String> record,
                                                             String headerKey) {
        return Arrays.stream(record.getDelegate().record().headers().toArray())
                .anyMatch(header -> header.key().equals(headerKey));
    }

    /**
     * Decode the String recordValue from kafka and create the MessageAdapter.
     * Does not retrieve the payload if stored in S3
     *
     * @param consumerRecord The consumer record pulled from kafka
     * @return Single of MessageAdapter
     */
    private Single<MessageAdapter> decodeMessageAndCreateAdapter(KafkaConsumerRecord<String, String> consumerRecord) {
        return Completable.fromAction(() -> contextLogger.debug(() -> "Decoding input record: "
                        + censorSensitiveData(consumerRecord.value())))
                .andThen(Single.defer(() -> Json.IMPL.decodeValueRelaxed(consumerRecord.value(), Message.class)
                        .toMaybe()
                        .map(decodedMessage -> {
                            incrementConsumerPartitionCounter(consumerRecord, decodedMessage);
                            return decodedMessage.withConsumedFromPartition(consumerRecord.partition())
                                    .withConsumedFromTopic(consumerRecord.topic());
                        })
                        .flatMapSingle(decodedMessage -> MessageAdapterV2Impl.createAdapter(decodedMessage,
                                messagePipeline.getPipelineManager(), consumerClientId, consumerBatchId))))
                .doOnError(err -> contextLogger.error("Error creating MessageAdapter. "
                        + "No version found for kafka message while decoding: "
                        + censorSensitiveData(consumerRecord.value()) + ". Error: ", err));
    }

    /**
     * Increments the consumer counter metric for the given topic, partitionGroupName, and partition number.
     *
     * @param consumerRecord    Kafka Consumer Record
     * @param message           Decoded Message
     */
    private void incrementConsumerPartitionCounter(KafkaConsumerRecord<String, String> consumerRecord,
                                                   Message message) {
        String publishedToPartitionGroup = Objects.nonNull(message.getPublishedToPartitionGroup())
                ? message.getPublishedToPartitionGroup()
                : "null";
        defaultMetricRegistry.counter(MPFKafkaConsumer.class, MESSAGE_CONSUMER_PARTITION_COUNTER, List.of(
                Pair.of(MESSAGE_CONSUMER_GROUP_NAME_TAG, config.getConsumerGroupName()),
                Pair.of(MESSAGE_TOPIC_NAME_TAG, consumerRecord.topic()),
                Pair.of(MESSAGE_PARTITION_GROUP_NAME_TAG, publishedToPartitionGroup),
                Pair.of(MESSAGE_PARTITION_NUMBER_TAG, String.valueOf(consumerRecord.partition()))))
                .increment();
    }

    /**
     * Increment a counter for how many s3 throttling exceptions have been encountered.
     */
    protected void incrementS3ThrottlingExceptionCounter() {
        s3ThrottlingExceptionCounter.increment();
    }

    /**
     * Process a polled batch of records. Will attempt to throttle messages based on memory consumption if needed.
     *
     * @param pairs             List of KafkaConsumerRecords and their corresponding MessageAdapters
     * @return  Single list of processed KafkaConsumerRecords
     */
    private Single<List<KafkaConsumerRecord<String, String>>>
            processPoll(List<Pair<KafkaConsumerRecord<String, String>, MessageAdapter>> pairs) {
        var sample = commitTimerReference.getAndSet(null);
        if (sample != null) {
            sample.stop(commitTimer);
        }
        return Completable.fromAction(() ->
                contextLogger.debug("processPoll() called with " + pairs.size() + " records"))
                .andThen(Single.defer(() ->
                        wrapMetricInSingle(processRecords(pairs, 0), pollCompletionTimer)));
    }

    /**
     * Process records. Will filter messages by memory consumption and continue to call itself recursively until all
     * records are processed or the maxWaitCycles limit is reached
     *
     * @param pairs          List of KafkaConsumerRecords and their corresponding MessageAdapters
     * @param waitCycle      The wait cycle we are on (the depth of current recursion)
     * @return Single list of processed records
     */
    protected Single<List<KafkaConsumerRecord<String, String>>> processRecords(
            List<Pair<KafkaConsumerRecord<String, String>, MessageAdapter>> pairs, int waitCycle) {
        return Single.fromCallable(() -> {
            contextLogger.debug("processRecords() called with {} messages to process and waitCycle {}", pairs.size(),
                    waitCycle);
            return filterList(pairs);
        })
        .flatMap(lists -> {
            if (CollectionUtils.isNotEmpty(lists.get(true))) {
                return processRecords(lists)
                        .flatMap(records ->
                            processRemainingRecords(waitCycle, lists)
                                    .flatMapCompletable(processedRecords -> Completable.fromCallable(
                                            () -> records.addAll(processedRecords)))
                                    .toSingleDefault(records)
                        );
            } else {
                return processRemainingRecords(waitCycle, lists);
            }
        });
    }

    /**
     * Process a list of records that have been determined to be under the memory allocation limit.
     *
     * @param lists             Map containing list of records that there is room to process (true) and records there
     *                          is not room to process (false)
     * @return Single List of processed records
     */
    private Single<List<KafkaConsumerRecord<String, String>>> processRecords(
            Map<Boolean, List<Pair<KafkaConsumerRecord<String, String>, MessageAdapter>>> lists) {
        return Observable.fromIterable(lists.get(true))
                .flatMapSingle(pair ->
                        wrapMetricInCompletable(config.isBatchProcessingEnabled()
                                        ? wrapInMetricsCompletable(mpfController
                                        .processConsumerRecordWithBatchProcessing(pair.getLeft(),
                                        pair.getRight(), offsetTracker),"message.process.consumer.record")
                                        : mpfController.processConsumerRecord(pair.getLeft(), pair.getRight()),
                                messageProcessingTimer)
                                .doOnEvent(thr -> {
                                    Message message = ((Message) pair.getRight().getMessage());
                                    String memoryMapKey = getMemoryMapKey(message);
                                    MPFMessagePipelineManagerRegistry registry = MPFMessagePipelineManagerRegistry
                                            .getInstance();

                                    recordMessageSize(message, memoryMapKey, pair.getLeft().topic());

                                    registry.removeMessageFromQueue(memoryMapKey);
                                })
                                .doOnDispose(() -> {
                                    Message message = ((Message) pair.getRight().getMessage());
                                    MPFMessagePipelineManagerRegistry.getInstance()
                                            .removeMessageFromQueue(getMemoryMapKey(message));
                                })
                                .subscribeOn(Schedulers.io())
                                .andThen(Single.fromCallable(() -> Pair.of(pair.getLeft(), Timer.start())))
                                .onErrorResumeNext(throwable -> {
                                    if (MPFErrorHandlingUtil.isS3ThrottlingException(throwable)) {
                                        incrementS3ThrottlingExceptionCounter();
                                        pair.getLeft().getDelegate().record().headers().add(
                                                S3_EXCEPTION_ENCOUNTERED_HEADER,
                                                TRUE.toString().getBytes(StandardCharsets.UTF_8));
                                        return Single.just(Pair.of(pair.getLeft(), Timer.start()));
                                    }
                                    return Single.error(throwable);
                                }))
                .toList()
                .flatMap(kafkaRecordTimerSamplePairs -> Observable.fromIterable(kafkaRecordTimerSamplePairs)
                        .map(kafkaRecordSamplePair -> {
                            kafkaRecordSamplePair.getRight().stop(defaultMetricRegistry.timer(MPFKafkaConsumer.class,
                                    MESSAGE_IDLE_TIMER,
                                    List.of(Pair.of(MESSAGE_CONSUMER_GROUP_NAME_TAG, config.getConsumerGroupName()),
                                            Pair.of(MESSAGE_TOPIC_NAME_TAG, kafkaRecordSamplePair.getLeft().topic()),
                                            Pair.of(MESSAGE_PARTITION_GROUP_NAME_TAG, Json.decodeValue(
                                                            kafkaRecordSamplePair.getLeft().key(),
                                                            PartitionGroupConfiguration.class)
                                                    .map(pgConfig -> Objects.nonNull(pgConfig.getPartitionGroupName())
                                                            ? pgConfig.getPartitionGroupName()
                                                            : DEFAULT_PARTITION_GROUP)
                                                    .orElse(DEFAULT_PARTITION_GROUP)))));
                            return kafkaRecordSamplePair.getLeft();
                        }).toList());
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
     * Attempt to process the remaining records that were not processed because it was determined there was not enough
     * memory.
     *
     * @param waitCycle         Wait cycle of current iteration
     * @param lists             Map containing list of records that there is room to process (true) and records there
     *                          corresponding messageAdapters
     * @return Single list of processed records
     */
    private Single<List<KafkaConsumerRecord<String, String>>>
            processRemainingRecords(int waitCycle, Map<Boolean,
            List<Pair<KafkaConsumerRecord<String, String>, MessageAdapter>>> lists) {
        if (CollectionUtils.isNotEmpty(lists.get(false))) {
            int maxWaitCycles = getMaxWaitCycles();
            if (waitCycle == maxWaitCycles) {
                maxWaitCyclesExceededCounter.increment();
                return Single.error(new MPFMaxWaitCyclesExceededException(String.format("Max wait cycle limit: %s "
                        + "reached for message poll. Unable to commit records. Please consider decreasing your "
                        + "messagePipeline's maxPollRecords or increasing "
                        + "messageMemoryConsumptionPercentage", maxWaitCycles),
                        Collections.emptyMap()));
            } else {
                waitCycleCounter.increment();
                return processRecords(lists.get(false), waitCycle + 1);
            }
        } else {
            return Single.just(List.of());
        }
    }

    /**
     * Get the max wait cycles.  This will either come from the mpf configuration settings inside the module
     * context or a default value of 4 will be used.
     *
     * @return The max number of cycles to wait.
     */
    private int getMaxWaitCycles() {

        return Optional.ofNullable(messagePipeline.getPipelineManager().getModuleContext().getKernelConfiguration())
                .map(KernelConfigurationSettingsTypeDefinition::getMpfConfigurationSetting)
                .map(MpfConfigurationSettingTypeDefinition::getMaxWaitCycles)
                .orElse(DEFAULT_MAX_WAIT_CYCLES);
    }

    /**
     * Filter a list of records into ones there is enough memory to process and ones that there is not enough memory.
     * If there is enough memory to process a record, it is put into the MPFMessagePipelineManagerRegistry's map
     * tracking total message memory consumption across the pod.
     *
     * @param pairs List of KafkaConsumerRecords and their corresponding MessageAdapters
     * @return Map where key == true is a list of records that there is enough memory to process
     *     key == false is a list of records that there is not enough memory to process
     */
    private Map<Boolean, List<Pair<KafkaConsumerRecord<String, String>, MessageAdapter>>>
            filterList(List<Pair<KafkaConsumerRecord<String, String>, MessageAdapter>> pairs) {
        return pairs.stream().collect(Collectors.groupingBy(pair -> {
            Optional<Set<String>> optOuts = messagePipeline.getPartitionGroupOptOutsForTopic(pair.getLeft().topic());
            if (optOuts.isPresent()) {
                if (optOuts.get().isEmpty()) {
                    contextLogger.debug(() -> "PartitionGroups list is empty for topic " + pair.getLeft().topic()
                            + ". Message will not be considered for throttling");
                    return true;
                }
                PartitionGroupConfiguration pgConfig = Json.decodeValue(pair.getLeft().key(),
                        PartitionGroupConfiguration.class).orElse(new PartitionGroupConfiguration());
                String pgName = StringUtils.isNotBlank(pgConfig.getPartitionGroupName())
                        ? pgConfig.getPartitionGroupName()
                        : DEFAULT_PARTITION_GROUP;
                if (optOuts.get().contains(pgName)) {
                    contextLogger.debug(() -> "PartitionGroup " + pgName + " is opted out of throttling for topic "
                            + pair.getLeft().topic() + ". Message will not be considered for throttling");
                    return true;
                }
                contextLogger.debug(() -> "Topic " + pair.getLeft().topic()
                        + " has throttlingOptOuts, but partitionGroup " + pgName + " is not present in the "
                        + "partitionGroupNames list. Message will be considered for throttling");
            } else {
                contextLogger.debug(() -> "No throttlingOptOuts set for topic " + pair.getLeft().topic()
                        + ". Message will be considered for throttling");
            }
            Message message = (Message) pair.getRight().getMessage();
            if (MPFMessagePipelineManagerRegistry.getInstance().checkAndUpdateSize(message.getTotalMessageSize(),
                    getMemoryMapKey(message), contextLogger, messagePipeline.getPipelineManager().getTLContext())) {
                contextLogger.debug(() -> "There is enough memory to consume key: " + message.getS3MessageKey());
                return true;
            } else if (message.getTotalMessageSize() > MPFMessagePipelineManagerRegistry.getInstance()
                    .getMaxConfiguredMemory()) {
                messageTooBigForMemoryAllocationCounter.increment();
                String errMsg = String.format("Message with totalMessageSize %s and key %s is too large for current "
                                + "memory allocation %s (%s%%). Messages in poll cannot be committed",
                        message.getTotalMessageSize(),
                        message.getS3MessageKey(),
                        MPFMessagePipelineManagerRegistry.getInstance().getMaxConfiguredMemory(),
                        MPFMessagePipelineManagerRegistry.getInstance().getMessageMemoryConsumptionPercentage());
                contextLogger.error(errMsg);
                throw new MPFMessageTooLargeException(errMsg);
            } else {
                contextLogger.warn("Not enough memory to consume message with key: " + message.getS3MessageKey());
                return false;
            }
        }));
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
                messagePipeline.getPipelineManager().getModuleContext().getApplicationName());
    }

    /**
     * The partitions for which the records polled are paused. The processing flag is set to true
     */
    public void pausePartitions() {
        if (isConsumerPaused.get()) {
            contextLogger.warn("Message processing should be paused");
        }
        isProcessing.incrementAndGet();

        contextLogger.debug(() -> "Pausing consumption");
        kafkaConsumer.pause();
    }

    /**
     * The partitions that were paused as part of the poll processing are resumed here.
     *
     * @return Completable
     */
    private Completable resumePartitions() {
        return Single.fromCallable(() -> {
            if (isProcessing.get() < 1) {
                contextLogger.warn("Processing is not started to resume");
            }
            isProcessing.decrementAndGet();

            contextLogger.debug("isConsumerPaused : {}", isConsumerPaused);
            boolean shouldResume = !shuttingDown && !isConsumerPaused.get();
            if (shouldResume) {
                contextLogger.debug(() -> "Resuming consumption");
            }
            return shouldResume;
        }).flatMapCompletable(resumedConsumer -> {
            if (resumedConsumer && isSeekNeededForResume.getAndSet(false)) {
                return setOffsetAndResumeConsumer();
            }
            return Completable.fromAction(kafkaConsumer::resume);
        });
    }

    /**
     * The partitions that were paused as part of the batch poll processing are resumed here.
     *
     * @return Completable
     */
    private Completable resumePartitionsAfterCommit() {
        if (!config.isBatchProcessingEnabled() || !offsetTracker.hasPollFinishedProcessing()
                || !isOuterBatchPollComplete.getAndSet(false)) {
            return Completable.complete();
        }
        return resumePartitions();
    }

    /**
     * Filter if the records should continue processing either if the records are available
     * or if the consumers are not paused
     *
     * @param records the kafka records
     * @return a boolean
     */
    private boolean shouldProcessRecords(List<KafkaConsumerRecord<String, String>> records) {
        lastPollTimeEpochMs = MessageUtils.getTimeNow();
        if (records == null || records.isEmpty()) {
            commitTimerReference.set(Timer.start());
            contextLogger.trace("Records are empty. Skipping to poll next records");
            return false;
        } else if (isConsumerPaused.get()) {
            contextLogger.warn("{} messages were polled before the consumer was paused because of "
                    + "HEALTH-CHECK/DEPLOYMENT. These messages will be re-polled when the consumer is resumed",
                    records.size());
            return false;
        }
        return true;
    }

    /**
     * Commits the records processed from the list of KafkaConsumerRecord.
     *
     * @param records list of KafkaConsumerRecords
     * @return a Completable
     */
    protected Completable consumerCommit(List<KafkaConsumerRecord<String, String>> records) {
        if (CollectionUtils.isEmpty(records)) {
            return resumePartitionsAfterCommit();
        }
        return Single.fromCallable(isConsumerClosed::get)
                .flatMapCompletable(consumerIsClosed -> consumerIsClosed
                        ? Completable.fromAction(() -> contextLogger.info("{} messages were processed, but will not"
                        + " be committed because the consumer was closed. These messages will be processed again at a"
                        + " later point", records.size()))
                        : Completable.defer(() ->
                        wrapMetricInCompletable(commitIfNeeded(records), kafkaOffsetMetricTimer)
                                .doOnComplete(() -> {
                                    commitTimerReference.set(Timer.start());
                                    contextLogger.debug(() -> "Committed offsets: "
                                            + censorSensitiveData(records));
                                })))
                .doOnError(err -> contextLogger.error("Failed to commit offset. Reason: ", err))
                .onErrorResumeNext(err -> resumePartitionsAfterCommit()
                        .onErrorComplete()
                        .andThen(Completable.defer(() -> Completable.error(err))))
                .andThen(Completable.defer(this::resumePartitionsAfterCommit));
    }

    /**
     * Commit any records whose partitions have not been revoked.
     *
     * @param records Records used to determine if commit is needed
     * @return Completable
     */
    private Completable commitIfNeeded(List<KafkaConsumerRecord<String, String>> records) {
        return Completable.defer(() -> {
            Map<TopicPartition, OffsetAndMetadata> commitMap = sortedOffsetMap(records);
            if (commitMap.isEmpty()) {
                return Completable.complete();
            }
            return ScheduledRxUtils
                    .completableFromFuture(kafkaConsumer.getDelegate().commit(commitMap).toCompletionStage());
        });
    }

    /**
     * Recreates the kafka consumer when the consumer polling errors out if the consumer is not shutting down
     *
     * @return Completable of complete
     */
    private Completable handleConsumerPollingError() {
        return closeKafkaConsumer()
                .flatMapCompletable(wasConsumerClosed -> wasConsumerClosed
                        ? recreateKafkaConsumer() : Completable.complete());
    }

    /**
     * Close the kafka consumer if it's not already closed.
     *
     * @return Single boolean indicating if this method closed the consumer (true) or if it was already closed (false)
     */
    private Single<Boolean> closeKafkaConsumer() {
        return Single.fromCallable(() -> {
            messagePipeline.getPipelineManager().getVertx().cancelTimer(pollWhileConsumerIsPausedTimerId);
            return isConsumerClosed.getAndSet(true);
        }).flatMap(consumerIsClosed -> {
            if (consumerIsClosed) {
                contextLogger.info("Kafka consumer is already closed.");
                return Single.just(false);
            } else {
                return kafkaConsumer.rxClose()
                        .doOnComplete(() -> contextLogger.info("Consumer closed successfully"))
                        .doOnError(err -> contextLogger.info("Consumer failed to close", err))
                        .doOnComplete(() -> Optional.ofNullable(offsetTracker)
                                .ifPresent(OffsetTracker::disableTimeBasedBatching))
                        .toSingleDefault(true);
            }
        });
    }

    /**
     * Recreates the kafka consumer if the consumer is not shutting down
     *
     * @return Completable indicating success of re-creating consumer
     */
    private Completable recreateKafkaConsumer() {
        if (shuttingDown) {
            return Completable.complete();
        }
        commitTimerReference.set(null);
        return Completable.fromAction(this::initializeOffsetTracker)
                .andThen(Completable.defer(() -> startPoll(true)))
                .doOnComplete(consumerRestartCounter::increment);
    }

    /**
     * This method takes a list of records of KafkaConsumerRecord and returns a
     * map of TopicPartition and OffsetAndMetadata that has the largest value of offset
     * for a given topic-partition. This is to avoid multiple offset commits for the same partitions
     * in a single call and also to prevent older offset to commit last (which caused messages
     * to be replayed).
     *
     * @param records list of KafkaConsumerRecord
     * @return a map of TopicPartition and OffsetAndMetadata
     */
    private Map<TopicPartition, OffsetAndMetadata> sortedOffsetMap(List<KafkaConsumerRecord<String, String>> records) {
        return records.stream()
                .filter(this::isPartitionAssignedForRecord)
                .collect(Collectors.groupingBy(record -> record.topic() + "~" + record.partition(),
                        Collectors.maxBy(Comparator.comparingLong(KafkaConsumerRecord::offset))))
                .values().stream()
                .filter(Optional::isPresent)
                .map(Optional::get)
                .collect(Collectors.toMap(record -> new TopicPartition(record.topic(), record.partition()),
                        record -> new OffsetAndMetadata().setOffset(record.offset() + 1)));
    }

    /**
     * Pauses message consumption until resumed with resumeMessageConsumption.
     *
     * @return Completable
     */
    @Override
    public Completable pauseMessageConsumption() {
        if (kafkaConsumer == null) {
            return Completable.complete();
        }

        return kafkaConsumer.rxAssignment()
                .onErrorReturn(err -> {
                    contextLogger.warn("Failed to determine assignment for kafka consumer", err);
                    return Set.of();
                }).flatMapCompletable(partitions -> Completable.fromAction(() -> {
                    activePausesOrResumes.incrementAndGet();
                    if (!isConsumerPaused.getAndSet(true)) {
                        kafkaConsumer.pause();
                        contextLogger.debug(() -> "Kafka consumer paused for either a health check or deployment.");
                    }
                }).andThen(Completable.defer(() -> kafkaConsumer.rxPause(partitions))))
                .observeOn(Schedulers.io())
                .doOnDispose(activePausesOrResumes::decrementAndGet)
                .doOnEvent(err -> activePausesOrResumes.decrementAndGet());
    }

    /**
     * True if the consumer is using batch processing or is paused for processing messages.
     *
     * @return True if the consumer is using batch processing or is paused for processing messages. False, otherwise
     */
    public boolean isProcessing() {
        return isProcessing.get() > 0;
    }

    /**
     * True if outer poll for batch processing has completed, indicating the consumer can resume once tracker is empty.
     *
     * @return True if outer poll for batch processing has completed. False if resuming or still processing.
     */
    public boolean isOuterBatchPollComplete() {
        return isOuterBatchPollComplete.get();
    }

    /**
     * Allows message consumption to resume.
     * <p>
     * If the Kafka consumer has not been created yet, creates it and the producer.
     * This is to avoid processing messages before the app's modules are finished starting up.
     * <p>
     * If the consumer does exist, manually finds the offset of the last committed message and seeks back to it.
     * This prevents skipped messages after resuming.
     *
     * @return Completable
     */
    @Override
    public Completable resumeMessageConsumption() {
        return Single.fromCallable(() -> kafkaConsumer == null)
                .flatMapCompletable(consumerIsNull -> {
                    if (consumerIsNull) {
                        return startPoll(true);
                    } else if (isConsumerPaused.getAndSet(false)) {
                        return setOffsetAndResumeConsumer();
                    } else {
                        return Completable.complete();
                    }
                });
    }

    /**
     * Makes call to set offset and resume consumer and resumes the consumer in case of exception.
     *
     * @return Completable
     */
    protected Completable setOffsetAndResumeConsumer() {
        // Only resume if not paused for pipeline or processing
        if (isConsumerPaused.get() || isProcessing() || shuttingDown) {
            return Completable.fromAction(() -> isSeekNeededForResume.set(true));
        }
        return Completable.fromAction(activePausesOrResumes::incrementAndGet)
                .andThen(Completable.defer(this::getCommittedOffsetsForResume))
                .andThen(Completable.defer(this::checkOffsetsForResume))
                .andThen(Completable.defer(this::seekToPreviousPosition))
                .doOnComplete(() -> {
                    isSeekNeededForResume.set(false);
                    resumeKafkaConsumer();
                })
                .andThen(Completable.defer(() -> kafkaConsumer.rxPaused()
                        .flatMapCompletable(partitions -> kafkaConsumer.rxResume(partitions))))
                .doOnDispose(activePausesOrResumes::decrementAndGet)
                .doOnEvent(err -> activePausesOrResumes.decrementAndGet())
                .observeOn(Schedulers.io());
    }

    /**
     * Find the committed offsets to seek to when resuming when batch processing is disabled.
     * If committed offset is unavailable, falls back to beginning offset.
     *
     * @return Completable
     */
    private Completable getCommittedOffsetsForResume() {
        return kafkaConsumer.rxAssignment()
                .onErrorReturn(err -> {
                    contextLogger.warn("Failed to determine assignment for kafka consumer when resuming", err);
                    return Set.of();
                })
                .flattenAsObservable(partitions -> partitions)
                .flatMapCompletable(partition -> kafkaConsumer.rxCommitted(partition)
                        .doOnError(err -> contextLogger.error("Failed to find committed offset for partition "
                                + partition, err))
                        .flatMap(offsetAndMetadata -> {
                            if (Objects.nonNull(offsetAndMetadata)) {
                                return Single.fromCallable(offsetAndMetadata::getOffset);
                            } else {
                                contextLogger.warn("Failed to find committed offset for partition "
                                        + partition + ", will seek to beginning offset");
                                return kafkaConsumer.rxBeginningOffsets(partition)
                                        .doOnError(err -> contextLogger.error("Failed to find beginning offset"
                                                + " for partition " + partition, err));
                            }
                        })
                        .doOnSuccess(offset -> partitionOffsetMapForResume.merge(partition, offset, Math::min))
                        .ignoreElement()
                        .onErrorComplete());
    }

    /**
     * Check if offset polled while consumer was paused is still valid. If not, use beginning offset for partition
     *
     * @return Completable
     */
    private Completable checkOffsetsForResume() {
        if (partitionOffsetMapForResume.isEmpty()) {
            return Completable.complete();
        }
        return Observable.fromIterable(partitionOffsetMapForResume.keySet())
                .flatMapSingle(partition -> kafkaConsumer.rxBeginningOffsets(partition)
                        .doOnSuccess(beginningOffset -> {
                            long currentOffset = partitionOffsetMapForResume.get(partition);
                            if (beginningOffset > currentOffset) {
                                contextLogger.warn("Offset {} is no longer valid for partition {}. Will resume at "
                                                + "the beginning offset {} for the partition.",
                                        currentOffset, partition, beginningOffset);
                                partitionOffsetMapForResume.put(partition, beginningOffset);
                            }
                        })
                        .onErrorReturn(err -> {
                            contextLogger.warn("Failed to find beginning offset for partition " + partition, err);
                            return partitionOffsetMapForResume.get(partition);
                        }))
                .ignoreElements();
    }

    /**
     * For any partitions that were polled while paused, seek back to their previous offset position.
     *
     * @return Completable
     */
    private Completable seekToPreviousPosition() {
        return Observable.fromIterable(partitionOffsetMapForResume.entrySet())
                .flatMapCompletable(partitionAndOffset ->
                        kafkaConsumer.rxSeek(partitionAndOffset.getKey(), partitionAndOffset.getValue())
                                .doOnError(err -> contextLogger.error("Failed to set kafka offset "
                                        + partitionAndOffset.getValue() + " for partition "
                                        + partitionAndOffset.getKey() + " when resuming message consumption", err))
                                .onErrorComplete())
                .doOnComplete(partitionOffsetMapForResume::clear);
    }

    /**
     * Checks if message consumption for any partitions of this consumer is paused when a message is not being processed
     *
     * @return True if any of this consumer's topic partitions are paused and there is no message being processed.
     */
    @Override
    public Single<Boolean> isMessageConsumptionPaused() {
        return Single.fromCallable(() -> {
            if (kafkaConsumer == null) {
                return false;
            } else {
                return !(kafkaConsumer.demand() > 0 || isProcessing());
            }
        });
    }

    private void resumeKafkaConsumer() {
        kafkaConsumer.resume();
        contextLogger.debug(() -> "Kafka consumer resumed.");
    }

    protected <T> Single<T> wrapInMetricsSingle(Single<T> action, String metric) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample ->
                        action.doOnEvent((val, ex) -> {
                            recordCounterMetricData(metric,ex);
                            recordTimerMetricData(metric, sample, ex);
                        })).observeOn(Schedulers.io());
    }

    protected Completable wrapInMetricsCompletable(Completable action, String metric) {
        return Single.fromCallable(Timer::start)
                .flatMapCompletable(sample ->
                        action.doOnEvent(ex -> {
                            recordCounterMetricData(metric,ex);
                            recordTimerMetricData(metric, sample, ex);
                        })).observeOn(Schedulers.io());
    }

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
}
