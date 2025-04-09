/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.kafka.TLKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.kafka.client.config.TLKafkaConsumerConfig;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.ConcurrentHashSet;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager.isPodShuttingDown;
import static com.tracelink.dnp.sdk.mpf.parallelconsumer.ProcessingManager.getPartitionLockKey;
import static com.tracelink.dnp.sdk.mpf.parallelconsumer.ProcessingManager.getPartitionLockRetryBackoff;

/**
 * Responsible for Kafka Consumer creation and polling Kafka for messages.
 * <p>
 * Created by Alex Stucki on 20DEC2024
 */
public class ParallelKafkaConsumer implements TLKafkaConsumer {

    private final Set<TopicPartition> pausedPartitions = new ConcurrentHashSet<>();
    // Map from locked partition to when that partition was assigned to this consumer.
    private final Map<TopicPartition, Long> lockedPartitionToAssignmentTimeMap = new ConcurrentHashMap<>();
    private final ContextLogger logger;
    private final PartitionQueueManager partitionQueueManager;
    private final ActionFetchAppMessageInfoMessagePipelineTypeDef config;
    private final ParallelConsumer parallelConsumerConfig;
    private static final int DEFAULT_SESSION_TIMEOUT_MS = 45000;
    private final Vertx vertx;
    private final AtomicInteger consumerState = new AtomicInteger(0);
    private final TLMessagePipeline messagePipeline;
    private final MPFKafkaClient mpfKafkaClient;
    private final AtomicLong numConsecutiveHealthCheckFailures = new AtomicLong(0);
    private final AtomicLong lastPollTimeEpochMs = new AtomicLong(0);
    private final long healthCheckPollIntervalMs;
    private final long healthCheckFailureThresholdMs;
    private final long maxMessageProcessingTimeInMs;
    private static final int HEALTH_CHECK_FAILURE_COUNT_LIVENESS_THRESHOLD = 5;
    private static final int PAUSE_RESUME_FAILURE_THRESHOLD = 3;
    private Disposable partitionLockAcquireDisposable;
    private Disposable pausePartitionRetryDisposable;
    private long healthCheckTimerId;
    private long pollTimerId;
    private final Map<TopicPartition, Integer> partitionFailureCount = new ConcurrentHashMap<>();
    private static final long CONSUMER_PARTITION_LOCK_THREAD_ID = 1L;

    /**
     * Constructor to initialize the parallel consumer.
     *
     * @param config                Config object containing Kafka consumer configuration
     * @param partitionQueueManager Partition Queue Manager
     * @param messagePipeline       Owning messagePipeline
     * @param mpfKafkaClient        MPF Kafka Client
     * @param contextLogger         Logger
     * @param vertx                 Vertx instance
     */
    public ParallelKafkaConsumer(ActionFetchAppMessageInfoMessagePipelineTypeDef config,
                                 PartitionQueueManager partitionQueueManager, TLMessagePipeline messagePipeline,
                                 MPFKafkaClient mpfKafkaClient, ContextLogger contextLogger, Vertx vertx) {
        this.config = config;
        this.parallelConsumerConfig = config.getParallelConsumer();
        this.partitionQueueManager = partitionQueueManager;
        this.logger = contextLogger;
        this.vertx = vertx;
        this.messagePipeline = messagePipeline;
        this.mpfKafkaClient = mpfKafkaClient;
        this.healthCheckPollIntervalMs = (long) config.getParallelConsumer().getConsumerMaxPollIntervalMs() * 2;
        this.healthCheckFailureThresholdMs = healthCheckPollIntervalMs * 3;
        this.maxMessageProcessingTimeInMs =
                TimeUnit.MINUTES.toMillis(config.getParallelConsumer().getMaxMessageProcessingTimeInMins());
    }

    /**
     * Initialize the Kafka consumer with the given bootstrap server address. Subscribe to topics and begin poll cycle.
     *
     * @return Single of created KafkaConsumer
     */
    @Override
    public Completable init() {
        return Maybe.defer(() -> {
            if (!shouldDoInit()) {
                logger.debug(() -> "Parallel Kafka consumer is already initialized or is shutting down. "
                        + "Current state is: " + ConsumerState.fromBitMask(consumerState.get()));
                return Maybe.empty();
            }
            return MPFConfigRetriever.getInstance().getKafkaBootstrapServerAddress().toMaybe();
        })
        .flatMapCompletable(bootstrapServerAddress -> {
            TLKafkaConsumerConfig kafkaConsumerConfig = TLKafkaConsumerConfig.builder()
                    .withBootstrapServers(bootstrapServerAddress)
                    .withEnableAutoCommit(false)
                    .withGroupId(config.getMessagePipelineName())
                    .withIsLocal(PropertiesUtils.isLocal())
                    .withIsolationLevel(TLKafkaConsumerConfig.TLKafkaConsumerIsolationLevel.READ_COMMITTED)
                    .withMaxPollRecords(parallelConsumerConfig.getConsumerMaxPollRecords())
                    .withMaxPollIntervalMs(parallelConsumerConfig.getConsumerMaxPollIntervalMs())
                    .withSessionTimeoutMs(DEFAULT_SESSION_TIMEOUT_MS)
                    .withPartitionAssignmentStrategy(CooperativeStickyAssignor.class.getCanonicalName())
                    .withConsumerClientId(config.getMessagePipelineName())
                    .build();
            partitionFailureCount.clear();
            pausedPartitions.clear();
            Set<String> topicsToPoll = config.getTopicsToPoll().stream()
                    .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic)
                    .collect(Collectors.toSet());
            return mpfKafkaClient.init(kafkaConsumerConfig, topicsToPoll);
        }).doOnComplete(() -> {
            logger.info("Successfully subscribed parallel kafka consumer");
            setInitializedState();
        });
    }

    /**
     * Set the state after initialization.
     */
    private void setInitializedState() {
        setMultipleStates(ConsumerState.PAUSED, ConsumerState.NEEDS_SEEK);
        clearMultipleStates(ConsumerState.INITIALIZING, ConsumerState.RESTARTING, ConsumerState.CLOSED);
    }

    /**
     * Indicate initialization should occur. Checks if state contains SHUTTING_DOWN and that it is not currently
     * INITIALIZING.
     *
     * @return true if initialization should occur, false otherwise
     */
    private boolean shouldDoInit() {
        return !isInState(ConsumerState.SHUTTING_DOWN) && compareAndSetState(ConsumerState.INITIALIZING);
    }

    @Override
    public Completable startPoll(boolean isAppStarted) {
        return Completable.fromAction(() -> {
            logger.debug(() -> "Attempting to start polling. Current state: "
                    + ConsumerState.fromBitMask(consumerState.get()));
            if ((isAppStarted || PropertiesUtils.isLocal()) && compareAndClearState(ConsumerState.PAUSED)) {
                logger.info("Beginning parallel consumer polling cycle");
                healthCheckTimerId = vertx.setPeriodic(healthCheckPollIntervalMs, id -> checkConsumerPollingHealth()
                        .subscribeOn(Schedulers.io())
                        .subscribe());
                poll();
            } else {
                String skipReason =  isAppStarted
                        ? "but the consumer was not paused"
                        : "but app startup has not completed";
                logger.debug(() -> "startPoll called on consumer " + skipReason);
            }
        });
    }

    @Override
    public Completable stopPoll() {
        // Consumer will be closed in the message pipeline after OffsetManager has committed the latest offsets
        return Completable.fromAction(() -> {
            setState(ConsumerState.SHUTTING_DOWN);
            logger.info("Parallel consumer polling has stopped");
        });
    }

    @Override
    public boolean isShuttingDown() {
        return isInState(ConsumerState.SHUTTING_DOWN);
    }

    @Override
    public Completable pauseMessageConsumption() {
        // No pause needed as consumer will pause itself when the queues reach the size limit
        return Completable.complete();
    }

    @Override
    public Completable resumeMessageConsumption() {
        return Completable.defer(() -> {
            if (mpfKafkaClient.isConsumerNull()) {
                logger.info(() -> "Resuming message consumption. Consumer is null and will be recreated");
                return init().andThen(Completable.defer(() -> startPoll(true)));
            } else if (isInState(ConsumerState.PAUSED)) {
                logger.info(() -> "Resuming message consumption. Consumer will seek to the latest offset and "
                        + "resume");
                return seekAndResume().ignoreElement().andThen(Completable.defer(() -> startPoll(true)));
            } else {
                logger.debug(() -> "The consumer has already resumed");
                return Completable.complete();
            }
        });
    }

    @Override
    public Single<Boolean> isMessageConsumptionPaused() {
        return Single.just(isInState(ConsumerState.PAUSED));
    }

    @Override
    public Single<List<KafkaConsumerRecord<String, String>>> processSqsMessages(
            List<KafkaConsumerRecord<String, String>> mpfSqsMessages) {
        // TODO TL-59795 do real SQS backoff impl.
        if (mpfSqsMessages.isEmpty()) {
            return Single.just(Collections.emptyList());
        }
        MPFKafkaConfig kafkaConfig = messagePipeline.getMpfKafkaConfig();
        return MPFKafkaConsumer.createConsumer(messagePipeline, kafkaConfig,
                new MPFController(messagePipeline, kafkaConfig), 1)
                .processSqsMessages(mpfSqsMessages);
    }

    /**
     * Remove revoked partitions from pausedPartitions set.
     *
     * @param revokedPartitions Revoked partitions
     */
    public void partitionsRevoked(Set<TopicPartition> revokedPartitions) {
        revokedPartitions.forEach(pausedPartitions::remove);
        revokedPartitions.forEach(lockedPartitionToAssignmentTimeMap::remove);
    }

    /**
     * Add assigned partition to newlyAssignedPartition set.
     *
     * @param assignedPartitions Assigned partitions
     */
    public void partitionsAssigned(Set<TopicPartition> assignedPartitions) {
        if (messagePipeline.useRedisOffsetManagement()) {
            long timeNow = MessageUtils.getTimeNow();
            assignedPartitions.forEach(partition -> lockedPartitionToAssignmentTimeMap.put(partition, timeNow));

            //todo check that this isn't too early to pause
            mpfKafkaClient.pausePartitions(assignedPartitions)
                    .doOnComplete(() -> pausedPartitions.addAll(assignedPartitions))
                    .doOnError(err -> {
                        logger.error("Failed to pause locked partitions " + assignedPartitions, err);
                        startTimerToPauseLockedPartitions();
                    })
                    .subscribeOn(Schedulers.io()).subscribe();
            startTimerToAcquirePartitionLocks();
        }
    }

    /**
     * Start observable timer to pause partitions that are assigned and lock, but not successfully paused.
     */
    private void startTimerToPauseLockedPartitions() {
        if (Objects.isNull(pausePartitionRetryDisposable) || pausePartitionRetryDisposable.isDisposed()) {
            pausePartitionRetryDisposable =
                    Observable.interval(parallelConsumerConfig.getRedisPartitionLockPollingIntervalMs() / 2,
                                    TimeUnit.MILLISECONDS)
                            .takeWhile(ign ->
                                    !pausedPartitions.containsAll(lockedPartitionToAssignmentTimeMap.keySet()))
                            .flatMapCompletable(ign -> {
                                Set<TopicPartition> partitionsToPause = lockedPartitionToAssignmentTimeMap.keySet()
                                        .stream()
                                        .filter(partition -> !pausedPartitions.contains(partition))
                                        .collect(Collectors.toSet());
                                return mpfKafkaClient.pausePartitions(partitionsToPause)
                                        .doOnComplete(() -> pausedPartitions.addAll(partitionsToPause))
                                        .doOnError(err -> logger.error("Failed to pause locked partitions "
                                                + partitionsToPause, err));
                            }).subscribeOn(Schedulers.io())
                            .subscribe();
        }
    }

    /**
     * Start observable timer to acquire locks for newly assigned partitions.
     */
    private void startTimerToAcquirePartitionLocks() {
        if (Objects.isNull(partitionLockAcquireDisposable) || partitionLockAcquireDisposable.isDisposed()) {
            partitionLockAcquireDisposable =
                    Observable.interval(parallelConsumerConfig.getRedisPartitionLockPollingIntervalMs(),
                                    TimeUnit.MILLISECONDS)
                    .takeWhile(ign -> !isInState(ConsumerState.SHUTTING_DOWN)
                            && !lockedPartitionToAssignmentTimeMap.isEmpty())
                    .doOnEach(ign -> logger.debug(() -> "Acquiring locks for assigned partitions. Currently there are "
                            + lockedPartitionToAssignmentTimeMap.size()
                            + " assigned partitions still trying to acquire locks."))
                    .flatMapCompletable(ign -> acquirePartitionLocks())
                    .subscribeOn(Schedulers.io())
                    .doOnDispose(() -> logger.debug(() -> "Stopped timer for acquiring locks for assigned partitions."))
                    .subscribe();
        }
    }

    /**
     * Acquire locks for newly assigned partitions. Once acquired, seeks to latest offset and resumes.
     * Partition must have been paused after it was assigned before we can seek and resume.
     * Any partitions that fail to acquire their lock or seek, will be added back to the lockedPartition map to retry.
     *
     * @return Completable after trying to acquire lock, seek, resume, and release lock for locked and paused partitions
     */
    private Completable acquirePartitionLocks() {
        if (!messagePipeline.useRedisOffsetManagement()) {
            return Completable.fromAction(lockedPartitionToAssignmentTimeMap::clear);
        }
        return Observable.fromIterable(lockedPartitionToAssignmentTimeMap.keySet())
                .flatMapSingle(partition -> acquirePartitionLock(partition)
                        .map(shouldSeek -> Pair.of(partition, shouldSeek)))
                .filter(Pair::getRight)
                .map(Pair::getLeft)
                .toList()
                .flatMapCompletable(partitionsToResume -> {
                    Map<TopicPartition, Long> removedPartitionAssignmentEntries = new ConcurrentHashMap<>();
                    partitionsToResume.forEach(partition -> removedPartitionAssignmentEntries.put(partition,
                            lockedPartitionToAssignmentTimeMap.remove(partition)));
                    return mpfKafkaClient.seekOffsetsAndResume(Set.copyOf(partitionsToResume))
                            .doOnSuccess(successfulPartitions -> {
                                successfulPartitions.forEach(pausedPartitions::remove);
                                partitionsToResume.stream()
                                        .filter(partition -> !successfulPartitions.contains(partition))
                                        .forEach(partition -> lockedPartitionToAssignmentTimeMap.put(partition,
                                                removedPartitionAssignmentEntries.get(partition)));
                                removedPartitionAssignmentEntries.clear();
                            }).flatMapCompletable(ign -> releasePartitionLocks(partitionsToResume));
                });
    }

    /**
     * Acquire lock for the given partition.
     *
     * @param partition Partition to acquire lock for
     * @return True if able to acquire lock, false if unable after exhausting retries.
     */
    private Single<Boolean> acquirePartitionLock(TopicPartition partition) {
        return MPFRedisClient.getInstance().rxAcquireLockWithExpiry(
                getPartitionLockKey(partition, config.getMessagePipelineName()), 0L,
                        parallelConsumerConfig.getRedisPartitionLockTimeoutMs(), CONSUMER_PARTITION_LOCK_THREAD_ID)
                .onErrorReturn(err -> {
                    logger.error("Error acquiring lock for assigned partition " + partition, err);
                    return false;
                }).map(lockAcquired -> {
                    boolean shouldSeekAndResume = lockAcquired;
                    long timeNow = MessageUtils.getTimeNow();
                    long timeToAcquireLockMs =
                            timeNow - lockedPartitionToAssignmentTimeMap.getOrDefault(partition, timeNow);
                    if (lockAcquired) {
                        logger.debug(() -> "Acquired lock for assigned partition " + partition + " after "
                                + timeToAcquireLockMs + " ms");
                    } else if (timeToAcquireLockMs > maxMessageProcessingTimeInMs) {
                        logger.warn(() -> "Unable to acquire lock for assigned partition " + partition + " within "
                                + maxMessageProcessingTimeInMs + " ms, will allow processing to start for partition.");
                        shouldSeekAndResume = true;
                    } else {
                        logger.debug(() -> "Unable to acquire lock for assigned partition " + partition + " after "
                                + timeToAcquireLockMs + " ms");
                    }
                    return shouldSeekAndResume;
                });
    }

    /**
     * Release lock for the given partitions.
     *
     * @param partitions Partitions to release lock for
     * @return Completable once locks are released
     */
    private Completable releasePartitionLocks(List<TopicPartition> partitions) {
        ExponentialRetryRx backoff = getPartitionLockRetryBackoff();
        return Observable.fromIterable(partitions)
                .flatMapCompletable(partition -> MPFRedisClient.getInstance()
                        .rxReleaseLock(getPartitionLockKey(partition, config.getMessagePipelineName()),
                                CONSUMER_PARTITION_LOCK_THREAD_ID)
                        .retryWhen(backoff)
                        .doOnComplete(() -> logger.debug(() -> "Released lock for assigned partition " + partition))
                        .doOnError(err -> logger.warn("Error releasing lock for assigned partition " + partition, err)),
                        true)
                .onErrorComplete();
    }

    /**
     * Poll Kafka records and add them to the partition queue. If the partition queue is full, pause the partition.
     * After the poll cycle, check all paused partitions and resume them if necessary.
     */
    private void poll() {
        Single.fromCallable(this::isShuttingDown)
                .flatMapCompletable(shuttingDown -> {
                    if (shuttingDown) {
                        return Completable.complete();
                    }
                    if (shouldDelayPoll()) {
                        return Completable.fromAction(this::pollWithDelay);
                    }
                    return mpfKafkaClient.poll(Duration.ofMillis(parallelConsumerConfig.getConsumerPollIntervalMs()))
                            .doOnSuccess(records -> {
                                lastPollTimeEpochMs.set(MessageUtils.getTimeNow());
                                logger.debug(() -> "Polled " + records.size() + " records from Kafka");
                            })
                            .flatMapCompletable(records -> {
                                if (isInState(ConsumerState.NEEDS_SEEK)) {
                                    if (MPFConfigRetriever.getInstance().useRedisOffsetManagement()) {
                                        logger.info("Kafka consumer is polling but a seek is required");
                                        return seekAndResume()
                                                .doOnSuccess(seekComplete -> {
                                                    if (seekComplete) {
                                                        poll();
                                                    } else {
                                                        pollWithDelay();
                                                    }
                                                }).ignoreElement();
                                    } else {
                                        clearState(ConsumerState.NEEDS_SEEK);
                                        return processPolledRecords(records);
                                    }
                                }
                                return processPolledRecords(records);
                            });
                })
                .onErrorComplete(err -> {
                    logger.error("Error polling Kafka records", err);
                    pollWithDelay();
                    return true;
                })
                .subscribeOn(Schedulers.io()).subscribe();
    }

    /**
     * Determine whether we should delay poll to allow partitions to be paused after assignment before acquiring lock
     *
     * @return True if there are partitions still trying to pause and polling should be delayed. False otherwise.
     */
    private boolean shouldDelayPoll() {
        if (!messagePipeline.useRedisOffsetManagement()) {
            return true;
        }
        long timeNow = MessageUtils.getTimeNow();
        // todo reconsider where to use time check
        return lockedPartitionToAssignmentTimeMap.entrySet().stream()
                .anyMatch(partitionTimeEntry -> !pausedPartitions.contains(partitionTimeEntry.getKey())
                        && timeNow - partitionTimeEntry.getValue() < maxMessageProcessingTimeInMs);
    }

    /**
     * Process a polled batch of records.
     *
     * @param records Records to process
     * @return  Completable
     */
    private Completable processPolledRecords(KafkaConsumerRecords<String, String> records) {
        return Observable.range(0, records.size())
                .map(records::recordAt)
                .filter(Objects::nonNull)
                .map(partitionQueueManager::addRecord)
                .concatMapCompletable(partitionOptional -> Completable.defer(() -> {
                    if (partitionOptional.isPresent()) {
                        return pausePartition(partitionOptional.get());
                    } else {
                        return Completable.complete();
                    }
                }))
                .andThen(Completable.defer(this::resumePartitionsIfNeeded))
                .andThen(Completable.defer(() -> {
                    if (isInState(ConsumerState.NEEDS_RESTART)) {
                        return closeAndRecreateConsumer();
                    }
                    if (records.isEmpty()) {
                        return Completable.fromAction(this::pollWithDelay);
                    } else {
                        return Completable.fromAction(this::poll);
                    }
                }));
    }

    /**
     * Call Kafka client to perform seek and resume. Clear the NEEDS_SEEK state if the seek was successful.
     *
     * @return Single of Boolean. True if seek was successful else false.
     */
    private Single<Boolean> seekAndResume() {
        return mpfKafkaClient.seekOffsetsAndResume()
                .doOnSuccess(seekComplete -> {
                    if (seekComplete) {
                        clearState(ConsumerState.NEEDS_SEEK);
                    }
                });
    }

    /**
     * Resume any paused partitions that are ready for resumption.
     *
     * @return Completable
     */
    private Completable resumePartitionsIfNeeded() {
        return Single.fromCallable(pausedPartitions::isEmpty)
                .flatMapCompletable(noPausedPartitions -> {
                    if (noPausedPartitions) {
                        return Completable.complete();
                    }
                    return Observable.fromIterable(pausedPartitions)
                            .filter(partition -> !lockedPartitionToAssignmentTimeMap.containsKey(partition)
                                    && partitionQueueManager.canContinueQueue(partition))
                            .flatMapCompletable(partition -> {
                                logger.debug(() -> "Resuming partition " + partition);
                                pausedPartitions.remove(partition);
                                return mpfKafkaClient.resumePartition(partition)
                                        .doOnComplete(() -> partitionFailureCount.remove(partition))
                                        .onErrorComplete(err -> {
                                            logger.error("Error resuming partition " + partition, err);
                                            pausedPartitions.add(partition);
                                            int failureCount = incrementPartitionFailureCount(partition);
                                            if (failureCount >= PAUSE_RESUME_FAILURE_THRESHOLD) {
                                                markConsumerForRestart();
                                            }
                                            return true;
                                        });
                            });
                });
    }

    /**
     * Pause a partition if it is not already paused.
     *
     * @param topicPartition Partition to pause
     * @return Completable
     */
    private Completable pausePartition(TopicPartition topicPartition) {
        return Single.fromCallable(() -> pausedPartitions.contains(topicPartition))
                .flatMapCompletable(partitionIsPaused -> {
                    if (partitionIsPaused) {
                        return Completable.complete();
                    }
                    logger.debug(() -> "Pausing partition " + topicPartition + " due to full queue");
                    return mpfKafkaClient.pausePartition(topicPartition)
                            .doOnComplete(() -> {
                                pausedPartitions.add(topicPartition);
                                partitionFailureCount.remove(topicPartition);
                            }).onErrorComplete(err -> {
                                logger.error("Error pausing partition " + topicPartition, err);
                                int failureCount = incrementPartitionFailureCount(topicPartition);
                                if (failureCount >= PAUSE_RESUME_FAILURE_THRESHOLD) {
                                    markConsumerForRestart();
                                }
                                return true;
                            });
                });
    }

    /**
     * Increment failure count when a partition fails to pause or resume.
     *
     * @param partition Partition that failed to pause/resume
     * @return updated failure count
     */
    private int incrementPartitionFailureCount(TopicPartition partition) {
        return partitionFailureCount.compute(partition, (topicPartition, failures) ->
                Objects.isNull(failures) ? 1 : failures + 1);
    }

    /**
     * Set a timer to poll Kafka records after a delay.
     */
    private void pollWithDelay() {
        pollTimerId = vertx.setTimer(parallelConsumerConfig.getConsumerPollIntervalMs(), id -> poll());
    }

    private Completable checkConsumerPollingHealth() {
        return Single.fromCallable(this::shouldSkipHealthCheck)
                .flatMapCompletable(skipHealthCheck -> {
                    if (skipHealthCheck) {
                        return Completable.complete();
                    } else if (mpfKafkaClient.isConsumerNull()
                            && !messagePipeline.getPipelineManager().isPausedForStartup()
                            && !messagePipeline.getPipelineManager().isPausedForSqsProcessing()) {
                        logger.warn("Kafka consumer is null. This MPF consumer has failed its"
                                        + " health check {} times in a row. Recreating the kafka consumer.",
                                numConsecutiveHealthCheckFailures.incrementAndGet());
                        return init().andThen(Completable.defer(() -> startPoll(true)));
                    }
                    long timeSinceLastPollMs = MessageUtils.getTimeNow() - lastPollTimeEpochMs.get();
                    if (timeSinceLastPollMs >= healthCheckFailureThresholdMs) {
                        logger.warn("Kafka consumer has not polled kafka in {} ms. This MPF consumer has failed"
                                        + " its health check {} times in a row. Restarting the kafka consumer.",
                                timeSinceLastPollMs, numConsecutiveHealthCheckFailures.incrementAndGet());
                        if (numConsecutiveHealthCheckFailures.get() > HEALTH_CHECK_FAILURE_COUNT_LIVENESS_THRESHOLD) {
                            logger.error("This MPF consumer has failed its health check more than {} times in a row. "
                                            + "Restarting the kafka consumer by setting liveness to false.",
                                    HEALTH_CHECK_FAILURE_COUNT_LIVENESS_THRESHOLD);
                            vertx.cancelTimer(healthCheckTimerId);
                            LivenessManager.getInstance().setAliveStatusFalse("Message consumer has failed health "
                                    + "check " + numConsecutiveHealthCheckFailures + " times in a row.");
                        } else {
                            return closeAndRecreateConsumer();
                        }
                    } else {
                        logger.debug(() -> "Clearing numConsecutiveHealthCheckFailures, currently: "
                                + numConsecutiveHealthCheckFailures.get());
                        numConsecutiveHealthCheckFailures.set(0);
                    }
                    return Completable.complete();
                });
    }

    /**
     * Indicate if health check should be skipped.
     *
     * @return boolean indicating whether health check should be skipped or not
     */
    private boolean shouldSkipHealthCheck() {
        return isShuttingDown() || isPodShuttingDown()
                || (messagePipeline.getPipelineManager().isPausedForStartup() && !PropertiesUtils.isLocal())
                || (messagePipeline.getPipelineManager().isPausedForSqsProcessing() && !PropertiesUtils.isLocal());
    }

    /**
     * Set flag to recreate the consumer.
     */
    public void markConsumerForRestart() {
        logger.info("Marking consumer for restart");
        setState(ConsumerState.NEEDS_RESTART);
    }

    /**
     * Close and then recreate the Kafka Consumer.
     *
     * @return Completable
     */
    private Completable closeAndRecreateConsumer() {
        return Single.fromCallable(() -> compareAndSetState(ConsumerState.RESTARTING))
                .flatMapCompletable(doRestart -> {
                    if (!doRestart) {
                        return Completable.complete();
                    }
                    logger.info(() -> "Closing and recreating Kafka consumer");
                    clearState(ConsumerState.NEEDS_RESTART);
                    return closeKafkaConsumer();
                }).onErrorComplete()
                .andThen(Completable.defer(this::recreateKafkaConsumer))
                .onErrorComplete();
    }

    /**
     * Close the kafka consumer if it's not already closed.
     *
     * @return Completable
     */
    private Completable closeKafkaConsumer() {
        return Single.fromCallable(() -> {
            vertx.cancelTimer(pollTimerId);
            vertx.cancelTimer(healthCheckTimerId);
            return compareAndSetState(ConsumerState.CLOSED);
        }).flatMapCompletable(doClose -> {
            if (!doClose) {
                logger.info("Kafka consumer is already closed.");
                return Completable.complete();
            } else {
                return mpfKafkaClient.closeKafkaConsumer()
                        .doOnComplete(() -> logger.info("Consumer closed successfully"))
                        .doOnError(err -> {
                            logger.info("Consumer failed to close", err);
                            clearState(ConsumerState.CLOSED);
                        });
            }
        });
    }

    /**
     * Recreates the kafka consumer if the consumer is not shutting down
     *
     * @return Completable indicating success of re-creating consumer
     */
    private Completable recreateKafkaConsumer() {
        if (isInState(ConsumerState.SHUTTING_DOWN)) {
            return Completable.complete();
        }
        return init().andThen(Completable.defer(() -> startPoll(true)));
    }

    /**
     * Indicate if the consumer is in the given state.
     *
     * @param state State to compare
     * @return True if the consumer is in the given state, else false
     */
    private boolean isInState(ConsumerState state) {
        return (consumerState.get() & state.getBit()) != 0;
    }

    /**
     * Compares current state with the new state and adds the new state if it is not already in this state.
     *
     * @param newState New state to set
     * @return true if the state was updated, else false
     */
    private boolean compareAndSetState(ConsumerState newState) {
        int currentState = consumerState.get();
        int updatedState = currentState | newState.getBit();
        if (currentState == updatedState) {
            logger.debug(() -> "Attempted to change consumer state to " + newState
                    + " but the consumer was already in this state");
            return false;
        }
        boolean changed = consumerState.compareAndSet(currentState, updatedState);

        if (changed) {
            logger.info("Consumer state updated to: {}", newState);
        } else {
            logger.debug(() -> "Failed to update consumer state to: " + newState + ". Current state: "
                    + ConsumerState.fromBitMask(consumerState.get()));
        }
        return changed;
    }

    /**
     * Clears the specified state only if it's currently set.
     *
     * @param state The ConsumerState to clear
     * @return true if the state was cleared, false if it wasn't set
     */
    public  boolean compareAndClearState(ConsumerState state) {
        int oldState = consumerState.getAndUpdate(currentState -> {
            if ((currentState & state.getBit()) != 0) {
                return currentState & ~state.getBit();
            }
            return currentState;
        });

        boolean wasCleared = (oldState & state.getBit()) != 0;
        if (wasCleared) {
            logger.info("Cleared consumer state {}. Updated state is {}.",
                    state, ConsumerState.fromBitMask(consumerState.get()));
        }

        return wasCleared;
    }

    /**
     * Clear the given state.
     *
     * @param state State to clear
     */
    private void clearState(ConsumerState state) {
        consumerState.updateAndGet(currentState -> currentState & ~state.getBit());
        logger.info("Clearing consumer state  {}. Updated state is {}.",
                state, ConsumerState.fromBitMask(consumerState.get()));
    }

    /**
     * Clear multiple states.
     *
     * @param states States to clear
     */
    private void clearMultipleStates(ConsumerState... states) {
        int statesToClear = 0;
        for (ConsumerState state : states) {
            statesToClear |= state.getBit();
        }
        final int mask = ~statesToClear;

        consumerState.updateAndGet(currentState -> currentState & mask);
        logger.info("Cleared consumer states: {}. Updated state is {}.",
                Arrays.toString(states), ConsumerState.fromBitMask(consumerState.get()));
    }

    /**
     * Set the given state.
     *
     * @param state State to set
     */
    private void setState(ConsumerState state) {
        consumerState.updateAndGet(currentState -> currentState | state.getBit());
        logger.info("Adding consumer state:  {}. Updated state is {}.",
                state, ConsumerState.fromBitMask(consumerState.get()) + ".");
    }

    /**
     * Set multiple states at once.
     *
     * @param states States to set
     */
    private void setMultipleStates(ConsumerState... states) {
        final int statesToSet = Arrays.stream(states)
                .mapToInt(ConsumerState::getBit)
                .reduce(0, (left, right) -> left | right);

        int updatedState = consumerState.updateAndGet(currentState -> currentState | statesToSet);

        logger.info("Added consumer states: {}. Updated state is {}.",
                Arrays.toString(states), ConsumerState.fromBitMask(updatedState));
    }

    /**
     * Return the set of current states
     *
     * @return Set of current states
     */
    protected Set<ConsumerState> getConsumerStates() {
        return ConsumerState.fromBitMask(consumerState.get());
    }

    /**
     * Enum holding possible values for consumer state.
     */
    enum ConsumerState {
        SHUTTING_DOWN(1),
        PAUSED(1 << 1),
        CLOSED(1 << 2),
        NEEDS_RESTART(1 << 3),
        RESTARTING(1 << 4),
        INITIALIZING(1 << 5),
        NEEDS_SEEK(1 << 6);

        private final int bit;

        ConsumerState(int bit) {
            this.bit = bit;
        }

        int getBit() {
            return bit;
        }

        /**
         * Return the ConsumerState(s) represented by the given bit mask.
         *
         * @param bitMask Bit Mask to get states from
         * @return Set of consumerState(s) in the Bit Mask
         */
        static Set<ConsumerState> fromBitMask(int bitMask) {
            Set<ConsumerState> states = EnumSet.noneOf(ConsumerState.class);
            for (ConsumerState state : ConsumerState.values()) {
                if ((bitMask & state.getBit()) != 0) {
                    states.add(state);
                }
            }
            return states;
        }
    }
}
