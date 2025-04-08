/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.ConcurrentHashSet;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.common.errors.WakeupException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.parallelconsumer.ProcessingManager.PROCESSOR_PARTITION_LOCK_THREAD_ID;
import static com.tracelink.dnp.sdk.mpf.parallelconsumer.ProcessingManager.getPartitionLockKey;
import static com.tracelink.dnp.sdk.mpf.parallelconsumer.ProcessingManager.getPartitionLockRetryBackoff;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.CONSUMER_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_KAFKA_COMMIT_SIZE;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_REDIS_COMMIT_SIZE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_MPF_REDIS_OFFSET_MANAGEMENT;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_59440_MPF_REDIS_OFFSET_MANAGEMENT;

/*
 * Class responsible for managing offsets for the parallel consumer.
 *
 * Created by Alex Stucki on 17DEC2024
 */
public class OffsetManager {
    public static final String FIELD_KEY_DELIMITER = ":";
    private final Map<TopicPartition, Long> offsetTracker = new ConcurrentHashMap<>();
    private final Map<TopicPartition, Long> kafkaCommittedOffsets = new ConcurrentHashMap<>();
    private final Map<String, Long> redisCommittedOffsets = new ConcurrentHashMap<>();
    private final Vertx vertx;
    private final ContextLogger logger;
    private final MPFKafkaClient mpfKafkaClient;
    private final long kafkaCommitIntervalMs;
    private final int kafkaCommitIntervalMessages;
    private final long redisCommitIntervalMs;
    private final int redisCommitIntervalMessages;
    private Long kafkaPollingTimerId;
    private Long redisPollingTimerId;
    private final AtomicInteger kafkaMessageBufferSize = new AtomicInteger(0);
    private final AtomicInteger redisMessageBufferSize = new AtomicInteger(0);
    private final AtomicBoolean isStarted = new AtomicBoolean(false);
    private final AtomicBoolean kafkaTimerIsSet = new AtomicBoolean(false);
    private final AtomicBoolean redisTimerIsSet = new AtomicBoolean(false);
    private final AtomicBoolean isConsumerRestarting = new AtomicBoolean(false);
    private final Set<TopicPartition> revokedPartitions = new ConcurrentHashSet<>();
    private final Set<String> assignedPartitions = new ConcurrentHashSet<>();
    private static final int COMMIT_FAILURE_THRESHOLD = 5;
    private final AtomicInteger commitFailureCount = new AtomicInteger(0);
    private Runnable recreateConsumerRunnable;
    private final DefaultMetricRegistry metricRegistry;
    private final String consumerGroupName;
    private final String offsetHashKey;
    public static final String RECREATE_CONSUMER_RUNNABLE_IS_NULL = "Recreate consumer runnable cannot be null";
    public static final String TL_CONTEXT_CANNOT_IS_NULL = "TLContext cannot be null";
    public static final String OFFSET_HASH_KEY_PREFIX = "MPF-OFFSETS:";
    private TLContext tlContext;

    /**
     * Constructor.
     *
     * @param vertx             Vertx instance
     * @param consumerConfig    ParallelConsumer configuration
     * @param mpfKafkaClient    MPF Kafka Client
     * @param metricRegistry    Default Metric Registry
     * @param consumerGroupName Consumer group name
     * @param contextLogger     Context logger
     */
    public OffsetManager(Vertx vertx, ParallelConsumer consumerConfig, MPFKafkaClient mpfKafkaClient,
                         DefaultMetricRegistry metricRegistry, String consumerGroupName, ContextLogger contextLogger) {
        this.vertx = vertx;
        this.logger = contextLogger;
        this.kafkaCommitIntervalMs = consumerConfig.getKafkaCommitIntervalMs();
        this.kafkaCommitIntervalMessages = consumerConfig.getKafkaCommitIntervalMessages();
        this.redisCommitIntervalMs = consumerConfig.getRedisCommitIntervalMs();
        this.redisCommitIntervalMessages = consumerConfig.getRedisCommitIntervalMessages();
        this.mpfKafkaClient = mpfKafkaClient;
        this.metricRegistry = metricRegistry;
        this.consumerGroupName = consumerGroupName;
        this.offsetHashKey = OFFSET_HASH_KEY_PREFIX + consumerGroupName;
    }

    /**
     * Initialize the OffsetManager.
     *
     * @param recreateConsumerRunnable Runnable to signal the consumer to be recreated
     * @param tlContext                Context used for feature flag evaluation.
     */
    public synchronized void init(Runnable recreateConsumerRunnable, TLContext tlContext) {
        if (Objects.isNull(recreateConsumerRunnable)) {
            throw new IllegalArgumentException(RECREATE_CONSUMER_RUNNABLE_IS_NULL);
        }
        if (Objects.isNull(tlContext)) {
            throw new IllegalArgumentException(TL_CONTEXT_CANNOT_IS_NULL);
        }
        this.recreateConsumerRunnable = recreateConsumerRunnable;
        this.tlContext = tlContext;
        if (isStarted.compareAndSet(false, true)) {
            setKafkaCommitTimer();
            if (useRedisOffsetManagement()) {
                setRedisCommitTimer();
            }
        }
    }

    /**
     * Alert the offset manager that a record has finished processing.
     *
     * @param record    Record to record offset for
     */
    public void onCompletedProcessing(KafkaConsumerRecord<String, String> record) {
        TopicPartition topicPartition = new TopicPartition(record.topic(), record.partition());
        long offsetToCommit = record.offset() + 1;
        if (revokedPartitions.contains(topicPartition)) {
            logger.info("Commit of offset {} for partition {} to Kafka will be skipped because the partition has"
                    + " been revoked. Offset will be committed to Redis", offsetToCommit, topicPartition);
            // TODO TL-60842 release lock for partition
            if (useRedisOffsetManagement()) {
                commitOffsetToRedis(topicPartition, offsetToCommit)
                        .onErrorComplete()
                        .andThen(Completable.defer(() -> releasePartitionLock(topicPartition)))
                        .subscribeOn(Schedulers.io()).subscribe();
            }
        } else {
            Long currentOffset = offsetTracker.computeIfAbsent(topicPartition, tp -> 0L);
            if (offsetToCommit > currentOffset) {
                offsetTracker.put(topicPartition, offsetToCommit);
                incrementMessageBuffers();
            }
        }
    }

    /**
     * Release lock for the given partition.
     *
     * @param partition Partition to release lock for
     * @return Completable once lock is released
     */
    private Completable releasePartitionLock(TopicPartition partition) {
        // TODO only do if feature flag is enabled.
        ExponentialRetryRx backoff = getPartitionLockRetryBackoff();
        return MPFRedisClient.getInstance().rxReleaseLock(getPartitionLockKey(partition, consumerGroupName),
                        PROCESSOR_PARTITION_LOCK_THREAD_ID)
                .retryWhen(backoff)
                .doOnComplete(() -> logger.debug(() -> "Released lock for revoked partition " + partition))
                .doOnError(err -> logger.error("Error releasing lock for revoked partition " + partition, err));
    }

    /**
     * Performs a commit to Kafka if there are any offsets to commit and then sets a timer to commit again.
     */
    private void commitToKafkaIfNeeded() {
        Single.fromCallable(offsetTracker::isEmpty)
        .flatMapCompletable(offsetTrackerIsEmpty -> offsetTrackerIsEmpty
                ? Completable.complete()
                : commitLatestOffsetsToKafka())
                .doOnEvent(this::handleCompletedKafkaCommit)
        .subscribeOn(Schedulers.io()).subscribe();
    }

    /**
     * Performs a commit to redis if there are any offsets to commit and then sets a timer to commit again.
     */
    private void commitToRedisIfNeeded() {
        Single.fromCallable(offsetTracker::isEmpty)
                .flatMapCompletable(offsetTrackerIsEmpty -> offsetTrackerIsEmpty
                        ? Completable.complete()
                        : commitLatestOffsetsToRedis())
                .doOnEvent(this::handleCompletedRedisCommit)
                .subscribeOn(Schedulers.io()).subscribe();
    }

    /**
     * Commit the latest offsets for all partitions to Kafka.
     *
     * @return Completable
     */
    private Completable commitLatestOffsetsToKafka() {
        return commitLatestOffsetsToKafka(Map.copyOf(offsetTracker));
    }

    /**
     * Commit the latest offsets to Kafka.
     *
     * @param latestOffsets Map of latest offsets to commit
     * @return Completable
     */
    private Completable commitLatestOffsetsToKafka(Map<TopicPartition, Long> latestOffsets) {
        Map<TopicPartition, OffsetAndMetadata> offsetMap = latestOffsets.entrySet().stream()
                .filter(entry -> !isPartitionRevoked(entry.getKey())
                        && kafkaCommittedOffsets.computeIfAbsent(entry.getKey(), tp -> 0L) < entry.getValue())
                .peek(entry -> logger.info(() -> "Committing offset of " + entry.getValue() + " for topicPartition "
                        + entry.getKey() + " to Kafka"))
                .collect(Collectors.toMap(Map.Entry::getKey,
                        entry -> new OffsetAndMetadata().setOffset(entry.getValue())));
        if (!offsetMap.isEmpty()) {
            int commitSize = kafkaMessageBufferSize.getAndSet(0);
            logger.debug(() -> "Sending Kafka commit");
            return mpfKafkaClient.commitOffsets(offsetMap)
                    .doOnComplete(() -> {
                        kafkaCommittedOffsets.putAll(offsetMap.entrySet().stream()
                                .collect(Collectors.toMap(Map.Entry::getKey,
                                        entry -> entry.getValue().getOffset())));
                        metricRegistry.summary(this.getClass(), PC_KAFKA_COMMIT_SIZE,
                                List.of(Pair.of(CONSUMER_GROUP_NAME_TAG, consumerGroupName)))
                                .record(commitSize);
                    });
        } else {
            logger.debug(() -> "No offsets to commit to Kafka");
        }
        return Completable.complete();
    }

    /**
     * Commit the latest offsets for all partitions to Redis.
     *
     * @return Completable
     */
    private Completable commitLatestOffsetsToRedis() {
        return commitLatestOffsetsToRedis(Map.copyOf(offsetTracker));
    }

    /**
     * Commit the latest offsets to Redis.
     *
     * @param latestOffsets Map of latest offsets to commit
     * @return Completable
     */
    private Completable commitLatestOffsetsToRedis(Map<TopicPartition, Long> latestOffsets) {
        if (!useRedisOffsetManagement()) {
            return Completable.complete();
        }
        Map<String, String> offsetMap = latestOffsets.entrySet().stream()
                .map(entry ->
                        Pair.of(convertPartitionToFieldKey(entry.getKey()), entry.getValue()))
                .filter(pair ->
                        redisCommittedOffsets.computeIfAbsent(pair.getLeft(), p -> 0L) < pair.getRight())
                .peek(pair -> logger.info(() -> "Committing offset of " + pair.getValue() + " for topicPartition "
                        + pair.getKey() + " to Redis"))
                .collect(Collectors.toMap(Map.Entry::getKey, pair -> pair.getValue().toString()));
        if (!offsetMap.isEmpty()) {
            int commitSize = redisMessageBufferSize.getAndSet(0);
            logger.debug(() -> "Sending Redis commit");
            return MPFRedisClient.getInstance().rxSetMultipleHashFields(offsetHashKey, offsetMap)
                    .doOnComplete(() -> {
                        redisCommittedOffsets.putAll(offsetMap.entrySet().stream()
                                .collect(Collectors.toMap(Map.Entry::getKey,
                                        entry -> Long.valueOf(entry.getValue()))));
                        metricRegistry.summary(this.getClass(), PC_REDIS_COMMIT_SIZE,
                                        List.of(Pair.of(CONSUMER_GROUP_NAME_TAG, consumerGroupName)))
                                .record(commitSize);
                    });
        } else {
            logger.debug(() -> "No offsets to commit to Redis");
        }
        return Completable.complete();
    }

    /**
     * Commit a specific offset to redis.
     *
     * @param partition Partition to commit offset for
     * @param offset    Offset to commit
     * @return Completable
     */
    private Completable commitOffsetToRedis(TopicPartition partition, Long offset) {
        return MPFRedisClient.getInstance().rxSetMultipleHashFields(offsetHashKey,
                Map.of(convertPartitionToFieldKey(partition), offset.toString()))
                .doOnComplete(() -> logger.info("Committed offset of {} for topicPartition {} to Redis",
                        offset, partition))
                .doOnError(err -> logger.error("Error occurred during Redis commit of offset " + offset
                        + " for partition " + partition, err));
    }

    /**
     * Handle completing a commit. If no error, set the timer for the next commit. If an error occurred, and it is not a
     * WakeupException, increment the commit failure count and log a warning. If the number of consecutive commit
     * failures reaches the threshold, mark the Kafka consumer for restart.
     *
     * @param err Instance of error
     */
    private void handleCompletedKafkaCommit(Throwable err) {
        if (Objects.nonNull(err)) {
            if (err instanceof WakeupException) {
                logger.warn("Error occurred during kafka commit but will be ignored", err);
                setKafkaCommitTimer();
            } else {
                if (commitFailureCount.incrementAndGet() >= COMMIT_FAILURE_THRESHOLD) {
                    markKafkaConsumerForRestart();
                } else {
                    logger.error("Error occurred during Kafka commit.", err);
                    setKafkaCommitTimer();
                }
            }
        } else {
            commitFailureCount.set(0);
            setKafkaCommitTimer();
        }
    }

    /**
     * Set redis commit timer and log an encountered errors from the previous commit.
     *
     * @param err Error to log
     */
    private void handleCompletedRedisCommit(Throwable err) {
        if (Objects.nonNull(err)) {
            logger.error("Error occurred during Redis commit.", err);
        }
        if (useRedisOffsetManagement()) {
            setRedisCommitTimer();
        }
    }

    /**
     * Mark the Kafka consumer for restart. Set commit timer with delay to resume committing.
     */
    private void markKafkaConsumerForRestart() {
        logger.warn("Commit failure threshold of {} met. Marking Kafka consumer for restart",
                COMMIT_FAILURE_THRESHOLD);
        recreateConsumerRunnable.run();
        commitFailureCount.set(0);
        setCommitTimerAfterRecreate();
    }

    /**
     * Check if partition is revoked and remove from offsetTracker if it is revoked.
     *
     * @param topicPartition TopicPartition to check
     * @return true if partition is revoked, else false
     */
    private boolean isPartitionRevoked(TopicPartition topicPartition) {
        boolean isRevoked = revokedPartitions.contains(topicPartition);
        if (isRevoked) {
            offsetTracker.remove(topicPartition);
        }
        return isRevoked;
    }

    /**
     * Set commit timer at 3x the commit interval to allow the consumer to restart before attempting to commit again
     */
    private void setCommitTimerAfterRecreate() {
        isConsumerRestarting.set(true);
        setKafkaCommitTimer(kafkaCommitIntervalMs * 3);
    }

    private void setKafkaCommitTimer() {
        setKafkaCommitTimer(kafkaCommitIntervalMs);
    }

    /**
     * Set timer to commit to Kafka.
     */
    private synchronized void setKafkaCommitTimer(long intervalMs) {
        if (kafkaTimerIsSet.compareAndSet(false, true)) {
            logger.debug(() -> "Setting Kafka commit timer for " + intervalMs + " ms");
            kafkaPollingTimerId = vertx.setTimer(intervalMs, id -> {
                kafkaTimerIsSet.set(false);
                isConsumerRestarting.set(false);
                commitToKafkaIfNeeded();
            });
        }
    }

    /**
     * Set timer to commit to Kafka.
     */
    private synchronized void setRedisCommitTimer() {
        if (redisTimerIsSet.compareAndSet(false, true)) {
            logger.debug(() -> "Setting Redis commit timer for " + redisCommitIntervalMs + " ms");
            redisPollingTimerId = vertx.setTimer(redisCommitIntervalMs, id -> {
                redisTimerIsSet.set(false);
                commitToRedisIfNeeded();
            });
        }
    }

    /**
     * Increment the commit buffers and call to commit offsets to Redis and/or Kafka if the buffer's size is reached.
     */
    private synchronized void incrementMessageBuffers() {
        List<Completable> completables = new ArrayList<>();
        if (useRedisOffsetManagement()) {
            incrementRedisMessageBuffer(completables);
        }
        incrementKafkaMessageBuffer(completables);
        if (!completables.isEmpty()) {
            Completable.mergeDelayError(completables).subscribeOn(Schedulers.io()).subscribe();
        }
    }

    /**
     * Increment the redis buffer and commit offsets to Redis if the buffer's size is reached.'
     *
     * @param completables List of completables to add redis commit completable
     */
    private void incrementRedisMessageBuffer(List<Completable> completables) {
        int redisBufferSize = redisMessageBufferSize.incrementAndGet();
        if (redisBufferSize >= redisCommitIntervalMessages) {
            if (Objects.nonNull(redisPollingTimerId)) {
                vertx.cancelTimer(redisPollingTimerId);
                redisTimerIsSet.set(false);
            }
            logger.debug(() -> "Redis buffer has reached size of " + redisBufferSize + ". Committing offsets to Redis");
            completables.add(commitLatestOffsetsToRedis()
                    .doOnEvent(this::handleCompletedRedisCommit));
        }
    }

    /**
     * Increment the kafka buffer and commit offsets to Kafka if the buffer's size is reached.
     *
     * @param completables List of completables to add kafka commit completable
     */
    private void incrementKafkaMessageBuffer(List<Completable> completables) {
        int kafkaBufferSize = kafkaMessageBufferSize.incrementAndGet();
        if (kafkaBufferSize >= kafkaCommitIntervalMessages) {
            if (Objects.nonNull(kafkaPollingTimerId)) {
                vertx.cancelTimer(kafkaPollingTimerId);
                kafkaTimerIsSet.set(false);
            }
            logger.debug(() -> "Kafka buffer has reached size of " + kafkaBufferSize + ". Committing offsets to Kafka");
            if (!isConsumerRestarting.get()) {
                completables.add(commitLatestOffsetsToKafka()
                        .doOnEvent(this::handleCompletedKafkaCommit));
            }
        }
    }

    /**
     * Handle revoked partitions.
     *
     * @param revokedPartitions Set of revoked partitions
     */
    public void partitionsRevoked(Set<TopicPartition> revokedPartitions) {
        // TODO consider blocking in order to better commit to kafka/make sure commit completes before resume.
        Single.fromCallable(() -> {
            Map<TopicPartition, Long> revokedPartitionOffsets = new HashMap<>();
            revokedPartitions.forEach(partition -> {
                if (offsetTracker.containsKey(partition)) {
                    revokedPartitionOffsets.put(partition, offsetTracker.remove(partition));
                }
            });
            return revokedPartitionOffsets;
        }).flatMapCompletable(latestRevokedOffsets -> {
            Completable kafkaCommit = commitLatestOffsetsToKafka(latestRevokedOffsets)
                    .doOnError(err -> logger.error("Error occurred during Kafka commit for revoked partitions.", err));
            Completable redisCommit = commitLatestOffsetsToRedis(latestRevokedOffsets)
                    .doOnError(err -> logger.error("Error occurred during Redis commit for revoked partitions.", err));
            return Completable.mergeDelayError(List.of(kafkaCommit, redisCommit))
                    .onErrorComplete();
        }).doOnComplete(() -> {
            this.revokedPartitions.addAll(revokedPartitions);
            revokedPartitions.forEach(partition -> assignedPartitions.remove(convertPartitionToFieldKey(partition)));
        }).subscribeOn(Schedulers.io()).subscribe();;
    }

    /**
     * Handle Assigned Partitions.
     *
     * @param assignedPartitions Set of assigned partitions
     */
    public void partitionsAssigned(Set<TopicPartition> assignedPartitions) {
        // removeAll not supported by ConcurrentHashSet
        assignedPartitions.forEach(revokedPartitions::remove);
        assignedPartitions.forEach(partition ->
                this.assignedPartitions.add(convertPartitionToFieldKey(partition)));
    }

    /**
     * Convert from a TopicPartition to a field key.
     *
     * @param partition Partition to convert
     * @return String field key
     */
    private String convertPartitionToFieldKey(TopicPartition partition) {
        return partition.getTopic() + FIELD_KEY_DELIMITER + partition.getPartition();
    }

    /**
     * Convert from a field key to a TopicPartition.
     *
     * @param fieldKey Field key to convert
     * @return TopicPartition
     */
    private TopicPartition convertFieldKeyToPartition(String fieldKey) {
        String[] parts = fieldKey.split(FIELD_KEY_DELIMITER);
        return new TopicPartition(parts[0], Integer.parseInt(parts[1]));
    }

    /**
     * Cancel the commit timer and immediately commit records to Kafka
     *
     * @return Completable
     */
    public Completable shutdown() {
        return Completable.fromAction(() -> {
            if (Objects.nonNull(kafkaPollingTimerId)) {
                vertx.cancelTimer(kafkaPollingTimerId);
            }
        }).andThen(Completable.defer(() -> Completable.mergeDelayError(List.of(commitLatestOffsetsToKafka(),
                        commitLatestOffsetsToRedis()))))
                .andThen(Completable.defer(mpfKafkaClient::closeKafkaConsumer).onErrorComplete(err -> {
                    if (err instanceof WakeupException) {
                        logger.warn("Ignoring wakeup exception during parallel consumer shutdown", err);
                        return true;
                    }
                    logger.error("Failed to close parallel Kafka consumer", err);
                    return false;
                }))
            .doOnComplete(() -> logger.info("Completed offsetManager shutdown"));
    }

    /**
     * Get the latest recorded offsets from redis and compare with the in-memory offsets. The higher value will be used
     * as the latest offset.
     *
     * @param partitions Partitions to retrieve offsets for
     *
     * @return Map of TopicPartition to offset
     */
    public Single<Map<TopicPartition, Long>> getLatestOffsets(Set<TopicPartition> partitions) {
        if (partitions.isEmpty()) {
            logger.warn("No partitions provided to get latest offsets");
            return Single.just(Collections.emptyMap());
        }
        Map<TopicPartition, Long> latestOffsets = partitions.stream()
                .collect(Collectors.toMap(partition -> partition,
                        partition -> offsetTracker.getOrDefault(partition, 0L)));
        if (!useRedisOffsetManagement()) {
            return Single.just(latestOffsets);
        }
        List<String> fieldKeys = partitions.stream().map(this::convertPartitionToFieldKey).collect(Collectors.toList());
        return MPFRedisClient.getInstance().rxGetMultiHashFieldValue(offsetHashKey, fieldKeys)
                .onErrorReturn(err -> {
                    logger.error("Error retrieving latest offsets from Redis. Error will be ignored and offsets "
                            + "will be retrieved from Kafka and/or from in-memory", err);
                    return Collections.emptyMap();
                })
                .map(offsetMap -> {
                    offsetMap.forEach((fieldKey, offsetString) -> {
                        TopicPartition partition = convertFieldKeyToPartition(fieldKey);
                        try {
                            long redisOffset = Long.parseLong(offsetString);
                            long latestInMemOffset = latestOffsets.computeIfAbsent(partition, tp -> 0L);
                            redisCommittedOffsets.put(fieldKey, redisOffset);
                            if (redisOffset > latestInMemOffset) {
                                logger.info("Updating in-memory offset for partition {} to {}", partition,
                                        redisOffset);
                                offsetTracker.put(partition, redisOffset);
                                latestOffsets.put(partition, redisOffset);
                            }
                        } catch (NumberFormatException nfe) {
                            logger.warn("Invalid offset returned from redis for message pipeline: " + offsetHashKey
                                    + " and partition: " + fieldKey + ", Value was: " + offsetString, nfe);
                            latestOffsets.put(partition, offsetTracker.get(partition));
                        }
                    });
                    return latestOffsets;
                })
                .onErrorReturn(err -> {
                    logger.error("Error computing latest offsets. The error will be ignored and tracked offsets in"
                            + " memory will be used.", err);
                    return latestOffsets;
                });
    }

    /**
     * Indicate if redis offset management is enabled.
     *
     * @return True if enabled, else false
     */
    private boolean useRedisOffsetManagement() {
        if (tlContext instanceof DnpContextRx) {
            return FeatureToggleClient.check(TL_59440_MPF_REDIS_OFFSET_MANAGEMENT, DEFAULT_MPF_REDIS_OFFSET_MANAGEMENT,
                    (DnpContextRx) tlContext);
        } else if (tlContext instanceof DnpContextJs) {
            return FeatureToggleClient.check(TL_59440_MPF_REDIS_OFFSET_MANAGEMENT, DEFAULT_MPF_REDIS_OFFSET_MANAGEMENT,
                    ((DnpContextJs) tlContext).contextRx());
        } else if (tlContext instanceof DnpContext) {
            return FeatureToggleClient.check(TL_59440_MPF_REDIS_OFFSET_MANAGEMENT, DEFAULT_MPF_REDIS_OFFSET_MANAGEMENT,
                    (DnpContext) tlContext);
        }

        return DEFAULT_MPF_REDIS_OFFSET_MANAGEMENT;
    }
}
