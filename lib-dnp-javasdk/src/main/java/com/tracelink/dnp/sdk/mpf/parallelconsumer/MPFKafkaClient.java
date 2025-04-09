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
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.Handler;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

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
    private Function<Set<TopicPartition>, Single<Map<TopicPartition, Long>>> latestOffsetsFunction;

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
        if (Objects.isNull(latestOffsetsFunction)) {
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
     * Set the function for getting latest offsets;
     *
     * @param latestOffsetsFunction Function to provide latest offsets
     */
    public void setLatestOffsetsFunction(
            Function<Set<TopicPartition>, Single<Map<TopicPartition, Long>>> latestOffsetsFunction) {
        this.latestOffsetsFunction = latestOffsetsFunction;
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
     * Pause a given set of partitions
     *
     * @param topicPartitions Set of partitions to pause
     * @return Completable
     */
    public Completable pausePartitions(Set<TopicPartition> topicPartitions) {
        return kafkaConsumer.rxPause(topicPartitions);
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
     * @return Single of Boolean. True if assignment was retrieved successfully, else false
     */
    public Single<Boolean> seekOffsetsAndResume() {
        return getLatestOffsets()
                .flatMap(latestOffsets -> Observable.fromIterable(latestOffsets.entrySet())
                        .flatMapCompletable(entry -> kafkaConsumer.rxSeek(entry.getKey(), entry.getValue())
                                .onErrorComplete(err -> {
                                    logger.error("Failed to set kafka offset "
                                            + entry.getValue() + " for partition " + entry.getKey()
                                            + " when resuming message consumption", err);
                                    return true;
                                }), true)
                        .andThen(Single.defer(() -> kafkaConsumer.rxPaused()))
                        .flatMapCompletable(kafkaConsumer::rxResume)
                        .andThen(Maybe.just(true)))
                .switchIfEmpty(Single.just(false))
                .onErrorReturn(err -> {
                    logger.error("Error occurred while getting latest offsets and seeking to them", err);
                    return false;
                });
    }

    /**
     * Get the latest offsets and seek to them to resume message consumption for specific partitions.
     *
     * @param partitions Set of partitions to get latest offsets for
     * @return Single set of partitions that successfully resumed
     */
    public Single<List<TopicPartition>> seekOffsetsAndResume(Set<TopicPartition> partitions) {
        return getLatestOffsets(partitions)
                .flatMap(latestOffsets -> Observable.fromIterable(latestOffsets.entrySet())
                        .flatMapSingle(entry -> kafkaConsumer.rxSeek(entry.getKey(), entry.getValue())
                                .andThen(Single.defer(() -> Single.fromCallable(() -> Pair.of(entry.getKey(), true))))
                                .onErrorReturn(err -> {
                                    logger.error("Failed to set kafka offset "
                                            + entry.getValue() + " for partition " + entry.getKey()
                                            + " when resuming message consumption", err);
                                    return Pair.of(entry.getKey(), false);
                                }), true)
                        .filter(Pair::getRight)
                        .map(Pair::getLeft)
                        .toList()
                        .flatMap(seekedPartitions -> {
                            if (CollectionUtils.isNotEmpty(seekedPartitions)) {
                                return kafkaConsumer.rxResume(Set.copyOf(seekedPartitions))
                                        .toSingleDefault(seekedPartitions);
                            }
                            return Single.just(seekedPartitions);
                        }))
                .onErrorReturn(err -> {
                    logger.error("Error occurred while getting latest offsets and seeking to them", err);
                    return List.of();
                });
    }

    /**
     * Get the latest offsets for the consumer.
     *
     * @return Maybe of Map of TopicPartition to latest offset. Will be empty if assignment cannot be determined
     */
    private Maybe<Map<TopicPartition, Long>> getLatestOffsets() {
        Map<TopicPartition, Long> latestOffsets = new ConcurrentHashMap<>();

        return kafkaConsumer.rxAssignment()
                .doOnSuccess(partitions -> {
                    logger.debug(() -> "Kafka assignment reported the following partitions " + partitions);
                })
                .onErrorReturn(err -> {
                    logger.error("Failed to determine assignment for kafka consumer when resuming", err);
                    return Collections.emptySet();
                })
                .flatMapMaybe(partitions -> {
                    if (partitions.isEmpty()) {
                        return Maybe.empty();
                    }
                    return latestOffsetsFunction.apply(partitions)
                            .flatMap(offsetTracker -> Observable.fromIterable(partitions)
                                    .flatMapCompletable(partition ->
                                            sortLatestOffsets(offsetTracker, partition, latestOffsets))
                                    .andThen(Single.just(latestOffsets))).toMaybe();
                });
    }

    /**
     * Get the latest offsets for the given partitions.
     *
     * @param partitions Partitions to get the latest offsets for
     * @return Single of Map of TopicPartition to latest offset.
     */
    public Single<Map<TopicPartition, Long>> getLatestOffsets(Set<TopicPartition> partitions) {
        Map<TopicPartition, Long> latestOffsets = new ConcurrentHashMap<>();
        return latestOffsetsFunction.apply(partitions)
                .flatMap(offsetTracker -> Observable.fromIterable(partitions)
                        .flatMapCompletable(partition ->
                                sortLatestOffsets(offsetTracker, partition, latestOffsets))
                        .andThen(Single.just(latestOffsets)));
    }


    /**
     * Retrieve the latest committed offset for the given partition and update the latest offsets if necessary.
     *
     * @param offsetTracker Latest offsets tracked by OffsetManager
     * @param partition     Partition to update the latest offset for
     * @param latestOffsets Map holding final calculated latest offsets
     * @return Completable
     */
    private Completable sortLatestOffsets(Map<TopicPartition, Long> offsetTracker,
                                          TopicPartition partition,
                                          Map<TopicPartition, Long> latestOffsets) {
        Single<OffsetAndMetadata> committedSingle = kafkaConsumer.rxCommitted(partition)
                .doOnSuccess(committedOffset -> logger.debug(() -> "Latest Kafka committed offset for partition "
                        + partition + " is: " + (Objects.nonNull(committedOffset)
                        ? committedOffset.getOffset() : null)))
                .doOnError(err -> logger.error("Failed to find committed offset for partition "
                        + partition, err));
        Single<Long> beginningOffsetSingle = kafkaConsumer.rxBeginningOffsets(partition)
                .doOnSuccess(beginningOffset -> logger.debug(() -> "Beginning offset in Kafka for partition "
                        + partition + " is: " + beginningOffset))
                .doOnError(err -> logger.error("Failed to find beginning offset for partition "
                        + partition, err));
        Single<Long> endOffsetSingle = kafkaConsumer.rxEndOffsets(partition)
                .doOnSuccess(endOffset -> logger.debug(() -> "Ending offset in Kafka for partition "
                        + partition + " is: " + endOffset))
                .doOnError(err -> logger.error("failed to find ending offset for partition "
                        + partition, err));
        return Single.zip(committedSingle, beginningOffsetSingle, endOffsetSingle,
                (committedOffset, beginningOffset, endingOffset) -> {
                sortLatestOffsets(offsetTracker, partition, committedOffset, beginningOffset, endingOffset,
                        latestOffsets);
                return latestOffsets;
            })
        .ignoreElement()
        .onErrorComplete();
    }

    /**
     * Compare and update the latest offsets if the committed offset is higher than the current one in memory.
     *
     * @param offsetTracker     Latest offsets tracked by OffsetManager
     * @param partition         Partition to update the latest offset for
     * @param offsetAndMetadata Latest offsets from Kafka
     * @param beginningOffset   Beginning offset for the partition
     * @param endingOffset      Ending offset for the partition
     * @param latestOffsets     Map holding final calculated latest offsets
     */
    private void sortLatestOffsets(Map<TopicPartition, Long> offsetTracker, TopicPartition partition,
                                   OffsetAndMetadata offsetAndMetadata, Long beginningOffset, Long endingOffset,
                                   Map<TopicPartition, Long> latestOffsets) {
        long latestOffset;
        if (Objects.nonNull(offsetAndMetadata)) {
            if (offsetAndMetadata.getOffset() > offsetTracker.computeIfAbsent(partition, tp -> 0L)) {
                logger.info("Committed offset is higher than the highest committed "
                                + "offset in memory. Resetting partition {} to offset {}",
                        partition, offsetAndMetadata.getOffset());
                latestOffset = offsetAndMetadata.getOffset();
            } else if (offsetTracker.get(partition) > endingOffset) {
                logger.warn("Committed offset of {} is higher than the ending offset of {} for partition {}. Setting "
                                + "offset to the ending offset", offsetTracker.get(partition), endingOffset, partition);
                latestOffset = endingOffset;
            } else {
                latestOffset = offsetTracker.get(partition);
            }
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
