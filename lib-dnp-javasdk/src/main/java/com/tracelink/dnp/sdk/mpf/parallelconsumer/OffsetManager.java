/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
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
    private final MPFKafkaClient mpfKafkaClient;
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
     * @param mpfKafkaClient    MPF Kafka Client
     * @param contextLogger     Context logger
     */
    public OffsetManager(Vertx vertx, ParallelConsumer consumerConfig, MPFKafkaClient mpfKafkaClient,
                         ContextLogger contextLogger) {
        this.vertx = vertx;
        this.logger = contextLogger;
        this.kafkaCommitIntervalMs = consumerConfig.getKafkaCommitIntervalMs();
        this.kafkaCommitIntervalMessages = consumerConfig.getKafkaCommitIntervalMessages();
        this.mpfKafkaClient = mpfKafkaClient;
    }

    /**
     * Initialize the OffsetManager.
     *
     * @param kafkaConsumer KafkaConsumer
     */
    public synchronized void init(KafkaConsumer<String, String> kafkaConsumer) {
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
            return mpfKafkaClient.commitOffsets(offsetMap)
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
            .andThen(commitLatestOffsetsToKafka())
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
        return Map.copyOf(offsetTracker);
    }
}
