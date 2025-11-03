/*
 *  Copyright (C) 2025. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.MPFException;
import com.tracelink.dnp.sdk.TLLauncher;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.worldview.common.MPFBatchMetricRegistry;
import com.tracelink.dnp.sdk.exceptions.MPFMaxWaitCyclesExceededException;
import com.tracelink.dnp.sdk.exceptions.MPFMessageTooLargeException;
import com.tracelink.dnp.sdk.exceptions.MPFReBalancingInProgressException;
import com.tracelink.dnp.sdk.exceptions.MPFWaitCycleException;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MessageHolder;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.kafka.client.config.TLKafkaConsumerConfig;
import com.tracelink.wv.utils.common.util.Guid;
import io.micrometer.core.instrument.Counter;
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
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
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
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CONSUMER_POSITION_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_IDLE_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PROCESS_LATENCY_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_S3_THROTTLING_ERROR_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_TOPIC_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.POLL_COMPLETION_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInCompletable;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInSingle;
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
    private final String consumerClientId;
    private String consumerBatchId;
    private KafkaConsumer<String, String> kafkaConsumer;
    private OffsetTracker offsetTracker;
    private volatile long lastPollTimeEpochMs;
    private volatile boolean shuttingDown = false;
    private final AtomicBoolean isConsumerClosed = new AtomicBoolean(true);
    private final AtomicReference<Timer.Sample> commitTimerReference = new AtomicReference<>();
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
    static final int HEALTH_CHECK_FAILURE_COUNT_LIVENESS_THRESHOLD = 5;
    private final MPFBatchMetricRegistry mpfMetricRegistry;
    private final DefaultMetricRegistry defaultMetricRegistry;
    protected final ContextLogger contextLogger;
    private final Counter healthCheckFailureCounter;
    private final Counter s3ThrottlingExceptionCounter;
    private final Counter consumerRestartCounter;
    private final Map<String, Set<Integer>> assignedPartitions = new ConcurrentHashMap<>();
    public static final String MPF_CONSUMER_HEALTH_CHECK_FAILURE_COUNT = "mpf.consumer.health.check.failure";
    public static final String CONSUMER_CLIENT_ID_KEY = "client.id";
    public static final String CONSUMER_BATCH_ID_KEY = "client.batch.id";
    public static final String KAFKA_CONSUMER_RE_BALANCING_WARNING_LOG = "Messages were polled after the consumer "
            + "started re-balancing. This might cause messages to fail to commit.";
    public static final String MPF_CONSUMER_SESSION_TIMEOUT_MS = "mpfConsumerSessionTimeoutMs";
    private static final int DEFAULT_SESSION_TIMEOUT_MS = 45000;
    private final Optional<String> assignedTopic;
    public static final String WAIT_CYCLE_HEADER = "WAIT_CYCLE_HEADER";
    private final Set<TopicPartition> skippedMessages = new ConcurrentHashSet<>();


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
            skippedMessages.clear();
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
            skippedMessages.remove(topicPartition);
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
                        .doOnSuccess(records -> {
                            contextLogger.debug(() -> "Polling while paused to prevent consumer poll timeout expiration"
                                    + " returned " + records.size() + " records");
                            if (!records.isEmpty()) {
                                for (int i = 0; i < records.size(); i++) {
                                    KafkaConsumerRecord<String, String> record = records.recordAt(i);
                                    addRecordToSkippedMessages(record);
                                }
                            }
                        })
                        .ignoreElement();
            }
            return Completable.complete();
        });
    }

    /**
     * Add the partition a record belongs to the set.
     *
     * @param record Record to add
     */
    private void addRecordToSkippedMessages(KafkaConsumerRecord<String, String> record) {
        TopicPartition partition = new TopicPartition(record.topic(), record.partition());
        contextLogger.debug(() -> "Adding record from partition " + partition + " to skipped messages list");
        skippedMessages.add(partition);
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
        return init().doOnComplete(this::subscribeToPoll)
        .doOnError(err -> contextLogger.error("Failed to initialize MPFKafkaConsumer", err))
        .doOnComplete(() -> contextLogger.info("Successfully initialized MPFKafkaConsumer"));
    }

    /**
     * Subscribe to start polling the Kafka consumer. When polling completes close the kafka consumer if shutting down
     */
    private void subscribeToPoll() {
        poll()
                .doOnEvent(err -> cleanupAfterPollCompletion())
                .doOnDispose(this::cleanupAfterPollCompletion)
                .subscribeOn(Schedulers.io()).subscribe();
    }

    /**
     * Close the Kafka consumer after polling completes if this MPF consumer is shutting down
     */
    private void cleanupAfterPollCompletion() {
        contextLogger.info("MPF consumer polling has completed. The consumer is {}"
                + "shutting down", shuttingDown ? "" : "not ");
        if (shuttingDown) {
            stop().subscribe();
        }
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
                    if (th instanceof MPFReBalancingInProgressException || th instanceof CommitFailedException) {
                        subscribeToPoll();
                        return Completable.complete();
                    }
                    return closeAndRecreateConsumer();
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
                    // Don't re-poll on commit failure because may not have processed all messages in current poll.
                    if (th instanceof MPFReBalancingInProgressException) {
                        subscribeToPoll();
                        return Completable.complete();
                    }
                    return closeAndRecreateConsumer();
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
                                .sendMessageBatchToSqs(mpfSqsMessages, messagePipeline.getPipelineManager(), true)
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
    public static boolean doesConsumerRecordContainHeader(KafkaConsumerRecord<String, String> record,
                                                          String headerKey) {
        return Arrays.stream(record.getDelegate().record().headers().toArray())
                .anyMatch(header -> header.key().equals(headerKey));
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
     * @param records List of KafkaConsumerRecords
     * @return Single list of processed KafkaConsumerRecords
     */
    private Single<List<KafkaConsumerRecord<String, String>>>
            processPoll(List<KafkaConsumerRecord<String, String>> records) {
        var sample = commitTimerReference.getAndSet(null);
        if (sample != null) {
            sample.stop(commitTimer);
        }
        return Completable.fromAction(() ->
                contextLogger.debug("processPoll() called with " + records.size() + " records"))
                .andThen(Single.defer(() ->
                        wrapMetricInSingle(processRecords(records, 0), pollCompletionTimer)))
                .map(this::recordIdleTime);
    }

    /**
     * Process records. Will filter messages by memory consumption and continue to call itself recursively until all
     * records are processed or the maxWaitCycles limit is reached
     *
     * @param records   List of KafkaConsumerRecords
     * @param waitCycle The wait cycle we are on (the depth of current recursion)
     * @return Single list of processed records
     */
    protected Single<List<Pair<KafkaConsumerRecord<String, String>, Timer.Sample>>> processRecords(
            List<KafkaConsumerRecord<String, String>> records, int waitCycle) {
        return tryProcessRecords(records, waitCycle)
                .flatMap(recordMap -> processRemainingRecords(waitCycle, recordMap)
                        .map(processedRecords -> {
                            recordMap.computeIfAbsent(true,
                                    ign -> new ArrayList<>()).addAll(processedRecords);
                            return recordMap.get(true);
                        }));
    }

    /**
     * Process a list of records that have been determined to be under the memory allocation limit.
     *
     * @param records List of records to process
     * @return Single Map containing list of records that were processed (true) and records there was not room
     *          to process at the time (false)
     */
    private Single<Map<Boolean, List<Pair<KafkaConsumerRecord<String, String>, Timer.Sample>>>> tryProcessRecords(
            List<KafkaConsumerRecord<String, String>> records, int currentWaitCycle) {
        return Observable.fromIterable(records)
                .flatMapSingle(record ->
                        wrapMetricInCompletable(config.isBatchProcessingEnabled()
                                        ? wrapInMetricsCompletable(mpfController
                                        .processConsumerRecordWithBatchProcessing(new MessageHolder(record),
                                                offsetTracker, consumerClientId, consumerBatchId),
                                        "message.process.consumer.record")
                                        : mpfController.processConsumerRecord(new MessageHolder(record),
                                        consumerClientId, consumerBatchId), messageProcessingTimer)
                                .subscribeOn(Schedulers.io())
                                .andThen(Single.fromCallable(() -> Pair.of(record, Timer.start())))
                                .onErrorResumeNext(throwable -> {
                                    if (MPFErrorHandlingUtil.isS3ThrottlingException(throwable)) {
                                        incrementS3ThrottlingExceptionCounter();
                                    }
                                    if (!(throwable instanceof MPFWaitCycleException)) {
                                        record.getDelegate().record().headers().add(
                                                S3_EXCEPTION_ENCOUNTERED_HEADER,
                                                TRUE.toString().getBytes(StandardCharsets.UTF_8));
                                    }
                                    return Single.just(Pair.of(record, Timer.start()));
                                }))
                .toList()
                .map(pairs -> pairs.stream().collect(Collectors
                        .groupingBy(pair -> !(doesConsumerRecordContainHeader(pair.getLeft(), WAIT_CYCLE_HEADER)
                                && Integer.parseInt(new String(pair.getLeft().getDelegate().record().headers()
                                .lastHeader(WAIT_CYCLE_HEADER).value())) > currentWaitCycle))));
    }

    /**
     * Record idle time for each Kafka record in the list.
     *
     * @param kafkaRecordTimerSamplePairs List of pairs of kafka record and timer of when the record finished processing
     * @return List of kafka records
     */
    private List<KafkaConsumerRecord<String, String>> recordIdleTime(
            List<Pair<KafkaConsumerRecord<String, String>, Timer.Sample>> kafkaRecordTimerSamplePairs) {
        return kafkaRecordTimerSamplePairs
                .stream().map(kafkaRecordSamplePair -> {
                    kafkaRecordSamplePair.getRight().stop(defaultMetricRegistry.timer(MPFKafkaConsumer.class,
                            MESSAGE_IDLE_TIMER,
                            List.of(Pair.of(MESSAGE_CONSUMER_GROUP_NAME_TAG, config.getConsumerGroupName()),
                                    Pair.of(MESSAGE_TOPIC_NAME_TAG, kafkaRecordSamplePair.getLeft().topic()),
                                    Pair.of(MESSAGE_PARTITION_GROUP_NAME_TAG,
                                            MessageUtils.getPartitionGroupNameFromKafkaKey(
                                                    kafkaRecordSamplePair.getLeft())))));
                    return kafkaRecordSamplePair.getLeft();
                }).collect(Collectors.toList());
    }

    /**
     * Attempt to process the remaining records that were not processed because it was determined there was not enough
     * memory.
     *
     * @param waitCycle Wait cycle of current iteration
     * @param recordMap Map containing list of records that there is room to process (true) and
     *                  records there is not room to process (false)
     * @return Single list of processed records
     */
    private Single<List<Pair<KafkaConsumerRecord<String, String>, Timer.Sample>>>
            processRemainingRecords(int waitCycle, Map<Boolean,
            List<Pair<KafkaConsumerRecord<String, String>, Timer.Sample>>> recordMap) {
        if (CollectionUtils.isNotEmpty(recordMap.get(false))) {
            int maxWaitCycles = messagePipeline.getMaxWaitCycles();
            if (waitCycle >= maxWaitCycles) {
                // Should send error message to caller/DLQ from controller and not reach here.
                return Single.error(new MPFMaxWaitCyclesExceededException(String.format("Max wait cycle limit: %s "
                        + "reached for message poll. Unable to commit records. Please consider decreasing your "
                        + "messagePipeline's maxPollRecords or increasing "
                        + "messageMemoryConsumptionPercentage", maxWaitCycles)));
            } else {
                return processRecords(recordMap.get(false).stream().map(Pair::getLeft).collect(Collectors.toList()),
                        waitCycle + 1);
            }
        } else {
            return Single.just(List.of());
        }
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
            records.forEach(this::addRecordToSkippedMessages);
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
    private Completable closeAndRecreateConsumer() {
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
                .onErrorResumeNext(err -> {
                    if (err instanceof MPFFailedSeekException) {
                        contextLogger.error("Error seeking offsets. Consumer will be recreated to avoid skipping "
                                + "messages", err);
                        return closeAndRecreateConsumer();
                    }
                    return Completable.error(err);
                })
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
                                .doOnComplete(() -> skippedMessages.remove(partitionAndOffset.getKey()))
                                .doOnError(err -> contextLogger.error("Failed to set kafka offset "
                                        + partitionAndOffset.getValue() + " for partition "
                                        + partitionAndOffset.getKey() + " when resuming message consumption", err))
                                .onErrorResumeNext(err -> {
                                    if (err instanceof IllegalStateException) {
                                        return Completable.complete();
                                    } else if (skippedMessages.contains(partitionAndOffset.getKey())) {
                                        return Completable.error(new MPFFailedSeekException("Seek failed for partition "
                                                + partitionAndOffset.getKey()));
                                    }
                                    contextLogger.warn("Seek for partition {} failed, but will be ignored, as no "
                                            + "messages were polled from this partition", partitionAndOffset.getKey());
                                    return Completable.complete();
                                }))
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

    /**
     * Exception thrown when a seek fails and there are skipped messages from the target partition.
     */
    class MPFFailedSeekException extends MPFException {

        public MPFFailedSeekException(String message) {
            super(message);
        }
    }
}
