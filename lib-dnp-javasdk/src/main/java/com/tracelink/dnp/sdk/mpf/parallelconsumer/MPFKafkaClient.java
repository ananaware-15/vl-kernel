/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.kafka.client.config.TLKafkaConsumerConfig;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.Handler;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * MPF wrapper for Kafka consumer operations.
 *
 * @author astucki Created on 30JAN2025
 */
public class MPFKafkaClient {

    public static final String PARTITIONS_ASSIGNED_HANDLER_NULL = "Partitions assigned handler cannot be null";
    public static final String PARTITIONS_REVOKED_HANDLER_NULL = "Partitions revoked handler cannot be null";
    public static final String LATEST_OFFSETS_SUPPLIER_NULL = "Latest offsets supplier cannot be null";
    private KafkaConsumer<String, String> kafkaConsumer;
    private final ContextLogger logger;
    private final Vertx vertx;
    private Handler<Set<TopicPartition>> partitionsAssignedHandler;
    private Handler<Set<TopicPartition>> partitionsRevokedHandler;
    private Supplier<Single<Map<TopicPartition, Long>>> latestOffsetsSupplier;

    /**
     * Constructor.
     *
     * @param logger    ContextLogger
     * @param vertx     Vertx instance
     */
    public MPFKafkaClient(ContextLogger logger, Vertx vertx) {
        this.logger = logger;
        this.vertx = vertx;
    }

    /**
     * Init the consumer
     *
     * @param config        Kafka Consumer Config
     * @param topicsToPoll  Set of topics to poll
     * @return Completable
     */
    public Completable init(TLKafkaConsumerConfig config, Set<String> topicsToPoll) {
        return Completable.defer(() -> {
            validate();
            kafkaConsumer = KafkaConsumer.create(vertx, config.toMap());
            kafkaConsumer.partitionsAssignedHandler(partitionsAssignedHandler);
            kafkaConsumer.partitionsRevokedHandler(partitionsRevokedHandler);
            return kafkaConsumer.rxSubscribe(topicsToPoll);
        });
    }

    /**
     * Validate the required handlers and supplier before starting the consumer.
     */
    private void validate() {
        if (Objects.isNull(partitionsAssignedHandler)) {
            throw new IllegalArgumentException(PARTITIONS_ASSIGNED_HANDLER_NULL);
        }
        if (Objects.isNull(partitionsRevokedHandler)) {
            throw new IllegalArgumentException(PARTITIONS_REVOKED_HANDLER_NULL);
        }
        if (Objects.isNull(latestOffsetsSupplier)) {
            throw new IllegalArgumentException(LATEST_OFFSETS_SUPPLIER_NULL);
        }
    }

    /**
     * Set the partitions assigned handler;
     *
     * @param partitionsAssignedHandler Handler to call when partitions are assigned
     */
    public void setPartitionsAssignedHandler(Handler<Set<TopicPartition>> partitionsAssignedHandler) {
        if (Objects.isNull(partitionsAssignedHandler)) {
            this.partitionsAssignedHandler = null;
            throw new IllegalArgumentException(PARTITIONS_ASSIGNED_HANDLER_NULL);
        }
        this.partitionsAssignedHandler = partitionsAssigned -> {
            logger.info("Partitions assigned: {}", partitionsAssigned);
            partitionsAssignedHandler.handle(partitionsAssigned);
        };
    }

    /**
     * Set the partitions revoked handler;
     *
     * @param partitionsRevokedHandler Handler to call when partitions are revoked
     */
    public void setPartitionsRevokedHandler(Handler<Set<TopicPartition>> partitionsRevokedHandler) {
        if (Objects.isNull(partitionsRevokedHandler)) {
            this.partitionsRevokedHandler = null;
            throw new IllegalArgumentException(PARTITIONS_REVOKED_HANDLER_NULL);
        }
        this.partitionsRevokedHandler = partitionsRevoked -> {
            logger.info("Partitions revoked: {}", partitionsRevoked);
            partitionsRevokedHandler.handle(partitionsRevoked);
        };
    }

    /**
     * Set the supplier for getting latest offsets;
     *
     * @param latestOffsetsSupplier Supplier to provide latest offsets
     */
    public void setLatestOffsetsSupplier(Supplier<Single<Map<TopicPartition, Long>>> latestOffsetsSupplier) {
        this.latestOffsetsSupplier = latestOffsetsSupplier;
    }

    /**
     * Indicate if the consumer has been initialized or not.
     *
     * @return True if not initialized, else false
     */
    public boolean isConsumerNull() {
        return Objects.isNull(kafkaConsumer);
    }

    /**
     * Poll records from Kafka.
     *
     * @param timeout The maximum time to block (must not be greater than Long milliseconds)
     * @return Single of KafkaConsumerRecords
     */
    public Single<KafkaConsumerRecords<String, String>> poll(Duration timeout) {
        return kafkaConsumer.rxPoll(timeout);
    }

    /**
     * Resume a given partition.
     *
     * @param topicPartition Partition to resume
     * @return Completable
     */
    public Completable resumePartition(TopicPartition topicPartition) {
        return kafkaConsumer.rxResume(topicPartition);
    }

    /**
     * Pause a given partition
     *
     * @param topicPartition Partition to pause
     * @return Completable
     */
    public Completable pausePartition(TopicPartition topicPartition) {
        return kafkaConsumer.rxPause(topicPartition);
    }

    /**
     * Close the kafka consumer
     *
     * @return Completable
     */
    public Completable closeKafkaConsumer() {
        return kafkaConsumer.rxClose();
    }

    /**
     * Commit the provided offsets to Kafka.
     *
     * @param offsetMap Map of offsets to commit
     * @return Completable
     */
    public Completable commitOffsets(Map<TopicPartition, OffsetAndMetadata> offsetMap) {
        return ScheduledRxUtils.completableFromFuture(kafkaConsumer.getDelegate().commit(offsetMap)
                .toCompletionStage());
    }

    /**
     * Get the latest offsets and seek to them to resume message consumption.
     *
     * @return Completable
     */
    public Completable seekOffsetsAndResume() {
        return getLatestOffsets()
                .flatMapCompletable(latestOffsets -> Observable.fromIterable(latestOffsets.entrySet())
                        .flatMapCompletable(entry -> kafkaConsumer.rxSeek(entry.getKey(), entry.getValue())
                                .doOnComplete(() -> logger.debug("Seeking partition " + entry.getKey() + " to offset "
                                        + entry.getValue()))
                                .onErrorComplete(err -> {
                                    logger.error("Failed to set kafka offset "
                                            + entry.getValue() + " for partition " + entry.getKey()
                                            + " when resuming message consumption", err);
                                    return true;
                                }), true))
                .andThen(Completable.defer(() -> kafkaConsumer.rxPaused()
                        .flatMapCompletable(kafkaConsumer::rxResume)))
                .doOnComplete(() -> logger.debug(() -> "Consumer resumed successfully"));
    }

    /**
     * Get the latest offsets for the consumer.
     *
     * @return Single of Map of TopicPartition to latest offset
     */
    private Single<Map<TopicPartition, Long>> getLatestOffsets() {
        Map<TopicPartition, Long> latestOffsets = new ConcurrentHashMap<>();
        return latestOffsetsSupplier.get()
                .flatMap(offsetTracker -> kafkaConsumer.rxAssignment()
                        .onErrorReturn(err -> {
                            logger.error("Failed to determine assignment for kafka consumer when resuming", err);
                            return Set.of();
                        })
                        .flattenAsObservable(partitions -> partitions)
                        .flatMap(partition -> kafkaConsumer.rxCommitted(partition)
                                .doOnError(err -> logger.error("Failed to find committed offset for partition "
                                        + partition, err))
                                .flatMap(offsetAndMetadata -> kafkaConsumer.rxBeginningOffsets(partition)
                                        .doOnSuccess(beginningOffset -> sortLatestOffsets(offsetTracker, partition,
                                                offsetAndMetadata, beginningOffset, latestOffsets)))
                                .onErrorReturn(err -> {
                                    logger.error("Error getting and seeking to latest offset for partition: "
                                            + partition, err);
                                    return 0L;
                                })
                                .toObservable())
                        .toList()
                        .map(listOfOffsets -> latestOffsets)
                        .onErrorReturnItem(latestOffsets));
    }

    /**
     * Compare and update the latest offsets if the committed offset is higher than the current one in memory.
     *
     * @param offsetTracker     Latest offsets tracked by OffsetManager
     * @param partition         Partition to update the latest offset for
     * @param offsetAndMetadata Latest offsets from Kafka
     * @param beginningOffset   Beginning offset for the partition
     * @param latestOffsets     Map holding final calculated latest offsets
     */
    private void sortLatestOffsets(Map<TopicPartition, Long> offsetTracker, TopicPartition partition,
                                   OffsetAndMetadata offsetAndMetadata, Long beginningOffset,
                                   Map<TopicPartition, Long> latestOffsets) {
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
            logger.warn("Offset {} is no longer valid for partition {}. Will resume"
                            + " at the beginning offset {} for the partition.",
                    latestOffset, partition, beginningOffset);
            latestOffset = beginningOffset;
        }
        latestOffsets.put(partition, latestOffset);
    }
}
