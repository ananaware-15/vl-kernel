/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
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
    private long kafkaCommitIntervalMs = 5000;

    public OffsetManager(Vertx vertx, ContextLogger contextLogger) {
        this.vertx = vertx;
        this.logger = contextLogger;
    }

    public void init(KafkaConsumer<String, String> kafkaConsumer) {
        this.kafkaConsumer = kafkaConsumer;
        vertx.setTimer(kafkaCommitIntervalMs, id -> commitToKafkaIfNeeded());
    }

    /**
     * Alert the offset manager that a record has finished processing.
     *
     * @param record    Record to record offset for
     */
    public void onCompletedProcessing(KafkaConsumerRecord<String, String> record) {
        TopicPartition topicPartition = new TopicPartition(record.topic(), record.partition());
        long offsetToCommit = record.offset() + 1;
        Long currentOffset = offsetTracker.computeIfAbsent(topicPartition, tp -> offsetToCommit);
        if (offsetToCommit > currentOffset) {
            offsetTracker.put(topicPartition, offsetToCommit);
        }
    }

    /**
     * Performs a commit to Kafka if there are any offsets to commit and then sets a timer to commit again.
     */
    private void commitToKafkaIfNeeded() {
        Single.fromCallable(offsetTracker::isEmpty)
                .flatMapCompletable(offsetTrackerIsEmpty -> {
                    if (!offsetTrackerIsEmpty) {
                        Map<TopicPartition, Long> latestOffsets = Map.copyOf(offsetTracker);
                        Map<TopicPartition, OffsetAndMetadata> offsetMap = latestOffsets.entrySet().stream()
                                .filter(entry ->
                                        committedOffsets.computeIfAbsent(entry.getKey(), tp -> 0L) < entry.getValue())
                                .peek(entry -> logger.info("Committing offset of {} for topicPartition {} to "
                                        + "Kafka", entry.getValue(), entry.getKey()))
                                .collect(Collectors.toMap(Map.Entry::getKey,
                                        entry -> new OffsetAndMetadata().setOffset(entry.getValue())));
                        if (!offsetMap.isEmpty()) {
                            logger.info("Sending Kafka commit");
                            return ScheduledRxUtils.completableFromFuture(kafkaConsumer.getDelegate().commit(offsetMap)
                                            .toCompletionStage())
                                    .doOnComplete(() -> committedOffsets.putAll(offsetMap.entrySet().stream()
                                            .collect(Collectors.toMap(Map.Entry::getKey,
                                                    entry -> entry.getValue().getOffset()))));
                        }
                    }
                    return Completable.complete();
                })
                .doOnEvent(err -> {
                    if (Objects.nonNull(err)) {
                        logger.error("Error occurred during Kafka commit", err);
                        // TODO Handle error appropriately: TL-59793
                    }
                    vertx.setTimer(kafkaCommitIntervalMs, id -> commitToKafkaIfNeeded());
                })
                .subscribeOn(Schedulers.io()).subscribe();
    }

    /**
     * Handle revoked partitions.
     *
     * @param revokedPartitions Set of revoked partitions
     */
    public void partitionsRevoked(Set<TopicPartition> revokedPartitions) {
        // TODO TL-59796
    }
}
