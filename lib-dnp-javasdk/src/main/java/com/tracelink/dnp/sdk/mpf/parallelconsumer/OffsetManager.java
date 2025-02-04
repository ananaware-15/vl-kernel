/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.ConcurrentHashSet;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.kafka.common.errors.WakeupException;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * Class responsible for managing offsets for the parallel consumer.
 *
 * Created by Alex Stucki on 17DEC2024
 */
public class OffsetManager {
    private final Map<TopicPartition, Long> offsetTracker = new ConcurrentHashMap<>();
    private final Map<TopicPartition, Long> committedOffsets = new ConcurrentHashMap<>();
    private final Vertx vertx;
    private final ContextLogger logger;
    private KafkaConsumer<String, String> kafkaConsumer;
    private final long kafkaCommitIntervalMs;
    private final int kafkaCommitIntervalMessages;
    private Long kafkaPollingTimerId;
    private final AtomicInteger kafkaMessageBufferSize = new AtomicInteger(0);
    private final AtomicBoolean isStarted = new AtomicBoolean(false);
    private final AtomicBoolean timerIsSet = new AtomicBoolean(false);
    private final Set<TopicPartition> revokedPartitions = new ConcurrentHashSet<>();

    /**
     * Constructor.
     *
     * @param vertx             Vertx instance
     * @param consumerConfig    ParallelConsumer configuration
     * @param contextLogger     Context logger
     */
    public OffsetManager(Vertx vertx, ParallelConsumer consumerConfig, ContextLogger contextLogger) {
        this.vertx = vertx;
        this.logger = contextLogger;
        this.kafkaCommitIntervalMs = consumerConfig.getKafkaCommitIntervalMs();
        this.kafkaCommitIntervalMessages = consumerConfig.getKafkaCommitIntervalMessages();
    }

    /**
     * Initialize the OffsetManager.
     *
     * @param kafkaConsumer KafkaConsumer
     */
    public synchronized void init(KafkaConsumer<String, String> kafkaConsumer) {
        if (isStarted.compareAndSet(false, true)) {
            this.kafkaConsumer = kafkaConsumer;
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

    private void handleCompletedCommit(Throwable err) {
        if (Objects.nonNull(err)) {
            logger.error("Error occurred during Kafka commit", err);
            // TODO Handle error appropriately: TL-59793
            // Will need to handle
        }
        setCommitTimer();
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
            kafkaMessageBufferSize.set(0);
            logger.debug(() -> "Sending Kafka commit");
            return ScheduledRxUtils.completableFromFuture(kafkaConsumer.getDelegate().commit(offsetMap)
                            .toCompletionStage())
                    .doOnComplete(() -> committedOffsets.putAll(offsetMap.entrySet().stream()
                            .collect(Collectors.toMap(Map.Entry::getKey,
                                    entry -> entry.getValue().getOffset()))))
                    .onErrorComplete(err -> {
                        if (err instanceof WakeupException) {
                            logger.warn("Error occurred during kafka commit but will be ignored");
                            return true;
                        }
                        logger.error("Error occurred during Kafka commit", err);
                        return false;
                    });
        }
        return Completable.complete();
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
     * Set timer to commit to Kafka.
     */
    private synchronized void setCommitTimer() {
        if (timerIsSet.compareAndSet(false, true)) {
            vertx.setTimer(kafkaCommitIntervalMs, id -> {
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
            commitLatestOffsetsToKafka()
                    .doOnEvent(this::handleCompletedCommit)
                    .subscribeOn(Schedulers.io()).subscribe();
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
        })
        .andThen(commitLatestOffsetsToKafka());
    }

    /**
     * Get the latest recorded offsets;
     *
     * @return Map of TopicPartition to offset
     */
    protected Single<Map<TopicPartition, Long>> getLatestOffsets() {
        Map<TopicPartition, Long> latestOffsets = new ConcurrentHashMap<>();
        return kafkaConsumer.rxAssignment()
                .onErrorReturn(err -> {
                    logger.error("Failed to determine assignment for kafka consumer when resuming", err);
                    return Set.of();
                })
                .flattenAsObservable(partitions -> partitions)
                .flatMap(partition -> kafkaConsumer.rxCommitted(partition)
                        .doOnError(err -> logger.error("Failed to find committed offset for partition "
                                + partition, err))
                        .flatMap(offsetAndMetadata -> kafkaConsumer.rxBeginningOffsets(partition)
                                .doOnSuccess(beginningOffset -> {
                                    long latestOffset;
                                    if (offsetAndMetadata.getOffset()
                                            > offsetTracker.computeIfAbsent(partition, tp -> 0L)) {
                                        logger.info("Committed offset is higher than the highest committed "
                                                        + "offset in memory. Resetting partition {} to offset {}",
                                                partition, offsetAndMetadata.getOffset());
                                        latestOffset = offsetAndMetadata.getOffset();
                                    } else {
                                        latestOffset = offsetTracker.get(partition);
                                    }

                                    if (latestOffset < beginningOffset) {
                                        logger.warn("Offset {} is no longer valid for partition {}. Will resume at "
                                                        + "the beginning offset {} for the partition.",
                                                latestOffset, partition, beginningOffset);
                                        latestOffset = beginningOffset;
                                    }
                                    latestOffsets.put(partition, latestOffset);
                                })).onErrorReturn(err -> {
                                    logger.error("Error getting and seeking to latest offset for partition: "
                                            + partition, err);
                                    return 0L;
                                })
                        .toObservable())
                .toList()
                .map(listOfOffsets -> latestOffsets)
                .onErrorReturnItem(latestOffsets);
    }
}
