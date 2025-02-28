/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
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

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.CONSUMER_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_KAFKA_COMMIT_SIZE;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_KAFKA_COMMIT_SIZE_SUMMARY;

/*
 * Class responsible for managing offsets for the parallel consumer.
 *
 * Created by Alex Stucki on 17DEC2024
 */
public class OffsetManager {
    private final Map<TopicPartition, Long> offsetTracker = new ConcurrentHashMap<>();
    private final Map<TopicPartition, Long> committedOffsets = new ConcurrentHashMap<>();
    private final Vertx vertx;
    private final ContextLogger logger;
    private final MPFKafkaClient mpfKafkaClient;
    private final long kafkaCommitIntervalMs;
    private final int kafkaCommitIntervalMessages;
    private Long kafkaPollingTimerId;
    private final AtomicInteger kafkaMessageBufferSize = new AtomicInteger(0);
    private final AtomicBoolean isStarted = new AtomicBoolean(false);
    private final AtomicBoolean timerIsSet = new AtomicBoolean(false);
    private final AtomicBoolean isConsumerRestarting = new AtomicBoolean(false);
    private final Set<TopicPartition> revokedPartitions = new ConcurrentHashSet<>();
    private static final int COMMIT_FAILURE_THRESHOLD = 5;
    private final AtomicInteger commitFailureCount = new AtomicInteger(0);
    private Runnable recreateConsumerRunnable;
    private final DefaultMetricRegistry metricRegistry;
    private final String consumerGroupName;
    public static final String RECREATE_CONSUMER_RUNNABLE_IS_NULL = "Recreate consumer runnable cannot be null";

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
        this.mpfKafkaClient = mpfKafkaClient;
        this.metricRegistry = metricRegistry;
        this.consumerGroupName = consumerGroupName;
    }

    /**
     * Initialize the OffsetManager.
     *
     * @param recreateConsumerRunnable Runnable to signal the consumer to be recreated
     */
    public synchronized void init(Runnable recreateConsumerRunnable) {
        if (Objects.isNull(recreateConsumerRunnable)) {
            throw new IllegalArgumentException(RECREATE_CONSUMER_RUNNABLE_IS_NULL);
        }
        this.recreateConsumerRunnable = recreateConsumerRunnable;
        if (isStarted.compareAndSet(false, true)) {
            setCommitTimer();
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
            logger.info("Commit of offset {} for partition {} will be skipped because the partition has been "
                    + "revoked", offsetToCommit, topicPartition);
            // TODO TL-60841 commit to redis and release lock for partition
        } else {
            Long currentOffset = offsetTracker.computeIfAbsent(topicPartition, tp -> 0L);
            if (offsetToCommit > currentOffset) {
                offsetTracker.put(topicPartition, offsetToCommit);
                incrementKafkaMessageBuffer();
            }
        }
    }

    /**
     * Performs a commit to Kafka if there are any offsets to commit and then sets a timer to commit again.
     */
    private void commitToKafkaIfNeeded() {
        Single.fromCallable(offsetTracker::isEmpty)
        .flatMapCompletable(offsetTrackerIsEmpty -> offsetTrackerIsEmpty
                ? Completable.complete()
                : commitLatestOffsetsToKafka())
                .doOnEvent(this::handleCompletedCommit)
        .subscribeOn(Schedulers.io()).subscribe();
    }

    /**
     * Commit the latest offsets to Kafka.
     *
     * @return Completable
     */
    private Completable commitLatestOffsetsToKafka() {
        Map<TopicPartition, Long> latestOffsets = Map.copyOf(offsetTracker);
        Map<TopicPartition, OffsetAndMetadata> offsetMap = latestOffsets.entrySet().stream()
                .filter(entry -> !isPartitionRevoked(entry.getKey())
                        && committedOffsets.computeIfAbsent(entry.getKey(), tp -> 0L) < entry.getValue())
                .peek(entry -> logger.info(() -> "Committing offset of " + entry.getValue() + " for topicPartition "
                        + entry.getKey() + " to Kafka"))
                .collect(Collectors.toMap(Map.Entry::getKey,
                        entry -> new OffsetAndMetadata().setOffset(entry.getValue())));
        if (!offsetMap.isEmpty()) {
            int commitSize = kafkaMessageBufferSize.getAndSet(0);
            logger.debug(() -> "Sending Kafka commit");
            return mpfKafkaClient.commitOffsets(offsetMap)
                    .doOnComplete(() -> {
                        committedOffsets.putAll(offsetMap.entrySet().stream()
                                .collect(Collectors.toMap(Map.Entry::getKey,
                                        entry -> entry.getValue().getOffset())));
                        metricRegistry.counter(this.getClass(), PC_KAFKA_COMMIT_SIZE,
                                List.of(Pair.of(CONSUMER_GROUP_NAME_TAG, consumerGroupName)))
                                .increment(commitSize);
                        metricRegistry.summary(this.getClass(), PC_KAFKA_COMMIT_SIZE_SUMMARY,
                                List.of(Pair.of(CONSUMER_GROUP_NAME_TAG, consumerGroupName)))
                                .record(commitSize);
                    });
        }
        return Completable.complete();
    }

    /**
     * Handle completing a commit. If no error, set the timer for the next commit. If an error occurred, and it is not a
     * WakeupException, increment the commit failure count and log a warning. If the number of consecutive commit
     * failures reaches the threshold, mark the Kafka consumer for restart.
     *
     * @param err Instance of error
     */
    private void handleCompletedCommit(Throwable err) {
        if (Objects.nonNull(err)) {
            if (err instanceof WakeupException) {
                logger.warn("Error occurred during kafka commit but will be ignored", err);
                setCommitTimer();
            } else {
                if (commitFailureCount.incrementAndGet() >= COMMIT_FAILURE_THRESHOLD) {
                    markKafkaConsumerForRestart();
                } else {
                    logger.error("Error occurred during Kafka commit.", err);
                    setCommitTimer();
                }
            }
        } else {
            commitFailureCount.set(0);
            setCommitTimer();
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
        setCommitTimer(kafkaCommitIntervalMs * 3);
    }

    private void setCommitTimer() {
        setCommitTimer(kafkaCommitIntervalMs);
    }

    /**
     * Set timer to commit to Kafka.
     */
    private synchronized void setCommitTimer(long intervalMs) {
        if (timerIsSet.compareAndSet(false, true)) {
            vertx.setTimer(intervalMs, id -> {
                isConsumerRestarting.set(false);
                kafkaPollingTimerId = id;
                commitToKafkaIfNeeded();
                timerIsSet.set(false);
            });
        }
    }

    /**
     * Increment the commit buffer and call to commit offsets to Kafka if the buffer size is reached.
     */
    private synchronized void incrementKafkaMessageBuffer() {
        int bufferSize = kafkaMessageBufferSize.incrementAndGet();
        if (bufferSize >= kafkaCommitIntervalMessages) {
            if (Objects.nonNull(kafkaPollingTimerId)) {
                vertx.cancelTimer(kafkaPollingTimerId);
                timerIsSet.set(false);
            }
            logger.debug(() -> "Buffer has reached size of " + bufferSize + ". Committing offsets to Kafka");
            if (!isConsumerRestarting.get()) {
                commitLatestOffsetsToKafka()
                        .doOnEvent(this::handleCompletedCommit)
                        .subscribeOn(Schedulers.io()).subscribe();
            }
        }
    }

    /**
     * Handle revoked partitions.
     *
     * @param revokedPartitions Set of revoked partitions
     */
    public void partitionsRevoked(Set<TopicPartition> revokedPartitions) {
        revokedPartitions.forEach(offsetTracker::remove);
        this.revokedPartitions.addAll(revokedPartitions);
    }

    /**
     * Handle Assigned Partitions.
     *
     * @param assignedPartitions Set of assigned partitions
     */
    public void partitionsAssigned(Set<TopicPartition> assignedPartitions) {
        // removeAll not supported by ConcurrentHashSet
        assignedPartitions.forEach(revokedPartitions::remove);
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
        }).andThen(commitLatestOffsetsToKafka())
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
     * Get the latest recorded offsets;
     *
     * @return Map of TopicPartition to offset
     */
    public Map<TopicPartition, Long> getLatestOffsets() {
        return new ConcurrentHashMap<>(offsetTracker);
    }
}
