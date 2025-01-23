/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.mpf.kafka.TLKafkaConsumer;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.kafka.client.config.TLKafkaConsumerConfig;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.ConcurrentHashSet;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

/**
 * Responsible for Kafka Consumer creation and polling Kafka for messages.
 *
 * Created by Alex Stucki on 20DEC2024
 */
public class ParallelKafkaConsumer implements TLKafkaConsumer {

    private KafkaConsumer<String, String> kafkaConsumer;
    private final Set<TopicPartition> pausedPartitions = new ConcurrentHashSet<>();
    private final ContextLogger logger;
    private final PartitionQueueManager partitionQueueManager;
    private final RebalanceNotifier rebalanceNotifier;
    private final ActionFetchAppMessageInfoMessagePipelineTypeDef config;
    private final ParallelConsumer parallelConsumerConfig;
    private static final int DEFAULT_SESSION_TIMEOUT_MS = 45000;
    private final Vertx vertx;
    private final AtomicBoolean isShuttingDown = new AtomicBoolean(false);
    private final AtomicBoolean isConsumerPaused = new AtomicBoolean(false);

    /**
     * Constructor to initialize the parallel consumer.
     *
     * @param config                Config object containing Kafka consumer configuration
     * @param partitionQueueManager Partition Queue Manager
     * @param rebalanceNotifier     Rebalance listener
     * @param contextLogger         Logger
     * @param vertx                 Vertx instance
     */
    public ParallelKafkaConsumer(ActionFetchAppMessageInfoMessagePipelineTypeDef config,
                                 PartitionQueueManager partitionQueueManager, RebalanceNotifier rebalanceNotifier,
                                 ContextLogger contextLogger, Vertx vertx) {
        this.config = config;
        this.parallelConsumerConfig = config.getParallelConsumer();
        this.partitionQueueManager = partitionQueueManager;
        this.logger = contextLogger;
        this.vertx = vertx;
        this.rebalanceNotifier = rebalanceNotifier;
    }

    /**
     * Initialize the Kafka consumer with the given bootstrap server address. Subscribe to topics and begin poll cycle.
     *
     * @return Single of created KafkaConsumer
     */
    @Override
    public Completable init() {
        return MPFConfigRetriever.getInstance().getKafkaBootstrapServerAddress()
                .map(bootstrapServerAddress -> {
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

                    kafkaConsumer = KafkaConsumer.create(vertx, kafkaConsumerConfig.toMap());
                    kafkaConsumer.partitionsAssignedHandler(this::handlePartitionsAssigned);
                    kafkaConsumer.partitionsRevokedHandler(this::handlePartitionsRevoked);
                    return config.getTopicsToPoll().stream()
                            .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic)
                            .collect(Collectors.toSet());
                })
                .flatMapCompletable(topics -> kafkaConsumer.rxSubscribe(topics))
                .doOnComplete(() -> logger.info("Successfully subscribed parallel kafka consumer"));
    }

    @Override
    public Completable startPoll(boolean isAppStarted) {
        if (!isAppStarted && !PropertiesUtils.isLocal()) {
            return Completable.complete();
        }
        return Completable.fromAction(this::poll);
    }

    @Override
    public Completable stopPoll() {
        // Consumer will be closed in the message pipeline after OffsetManager has committed the latest offsets
        return Completable.fromAction(() -> isShuttingDown.compareAndSet(false, true));
    }

    @Override
    public boolean isShuttingDown() {
        return isShuttingDown.get();
    }

    @Override
    public Completable pauseMessageConsumption() {
        return Single.fromCallable(() -> Objects.nonNull(kafkaConsumer) && isConsumerPaused.compareAndSet(false, true))
                .flatMapCompletable(doPause -> {
                    if (doPause) {
                        logger.info("Pausing message consumption");
                        return kafkaConsumer.rxAssignment()
                                .flatMapCompletable(kafkaConsumer::rxPause);
                    }
                    return Completable.complete();
                });
    }

    @Override
    public Completable resumeMessageConsumption() {
        return Single.fromCallable(() -> Objects.isNull(kafkaConsumer))
                .flatMapCompletable(consumerIsNull -> {
                    if (consumerIsNull) {
                        return init().doOnComplete(this::poll);
                    } else if (isConsumerPaused.compareAndSet(true, false)) {
                        return seekOffsetsAndResume().doOnComplete(this::poll);
                    } else {
                        return Completable.complete();
                    }
                });
    }

    /**
     * Get the latest offsets and seek to them to resume message consumption.
     *
     * @return Completable
     */
    private Completable seekOffsetsAndResume() {
        return rebalanceNotifier.getLatestOffsets()
                .flatMapCompletable(latestOffsets -> Observable.fromIterable(latestOffsets.entrySet())
                        .flatMapCompletable(entry -> kafkaConsumer.rxSeek(entry.getKey(), entry.getValue())
                                .onErrorComplete(err -> {
                                    logger.error("Failed to set kafka offset "
                                            + entry.getValue() + " for partition " + entry.getKey()
                                            + " when resuming message consumption", err);
                                    return true;
                                })))
                .andThen(Completable.defer(() -> kafkaConsumer.rxPaused()
                        .flatMapCompletable(kafkaConsumer::rxResume)));
    }

    @Override
    public Single<Boolean> isMessageConsumptionPaused() {
        return Single.just(isConsumerPaused.get());
    }

    @Override
    public Single<List<KafkaConsumerRecord<String, String>>> processSqsMessages(
            List<KafkaConsumerRecord<String, String>> mpfSqsMessages) {
        return Single.error(new UnsupportedOperationException("Processing of SQS messages is managed in the "
                + "ProcessingManager for the parallel consumer implementation"));
    }

    /**
     * Handle partition assignment event and notify the rebalance listener.
     *
     * @param assignedPartitions Set of newly assigned partitions
     */
    private void handlePartitionsAssigned(Set<TopicPartition> assignedPartitions) {
        logger.info("Partitions assigned: {}", assignedPartitions);
        rebalanceNotifier.onPartitionsAssigned(assignedPartitions);
    }

    /**
     * Handle partition revocation event and notify the rebalance listener.
     *
     * @param revokedPartitions Set of revoked partitions
     */
    private void handlePartitionsRevoked(Set<TopicPartition> revokedPartitions) {
        logger.info("Partitions revoked: {}", revokedPartitions);
        rebalanceNotifier.onPartitionsRevoked(revokedPartitions);
    }

    /**
     * Poll Kafka records and add them to the partition queue. If the partition queue is full, pause the partition.
     * After the poll cycle, check all paused partitions and resume them if necessary.
     *
     * @return Completable to handle the poll cycle
     */
    private void poll() {
        Single.fromCallable(isShuttingDown::get)
                .flatMapCompletable(shuttingDown -> {
                    if (shuttingDown) {
                        return Completable.complete();
                    }
                    return kafkaConsumer.rxPoll(Duration.ofMillis(parallelConsumerConfig.getConsumerPollIntervalMs()))
                            .flatMapCompletable(records -> Observable.range(0, records.size())
                                    .map(records::recordAt)
                                    .filter(Objects::nonNull)
                                    .map(partitionQueueManager::addRecord)
                                    .concatMapCompletable(partitionOptional -> Completable.defer(() -> {
                                        if (partitionOptional.isPresent()) {
                                            return pausePartition(partitionOptional.get());
                                        } else {
                                            return Completable.complete();
                                        }
                                    })).andThen(Completable.defer(this::resumePartitionsIfNeeded))
                                    .doOnComplete(() -> {
                                        if (records.isEmpty()) {
                                            pollWithDelay();
                                        } else {
                                            poll();
                                        }
                                    }))
                            .onErrorComplete(err -> {
                                logger.error("Error polling Kafka records", err);
                                // TODO TL-59793
                                pollWithDelay();
                                return true;
                            });
                })
                .subscribeOn(Schedulers.io()).subscribe();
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
                            .filter(partitionQueueManager::canContinueQueue)
                            .flatMapCompletable(partition -> {
                                logger.debug(() -> "Resuming partition " + partition);
                                pausedPartitions.remove(partition);
                                return kafkaConsumer.rxResume(partition)
                                        .doOnError(err -> {
                                            logger.error("Error resuming partition " + partition, err);
                                            pausedPartitions.add(partition);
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
                    return kafkaConsumer.rxPause(topicPartition)
                            .doOnComplete(() -> pausedPartitions.add(topicPartition));
                });
    }

    /**
     * Set a timer to poll Kafka records after a delay.
     */
    private void pollWithDelay() {
        vertx.setTimer(parallelConsumerConfig.getConsumerPollIntervalMs(), id -> poll());
    }

    /**
     * Get the KafkaConsumer instance associated with this ParallelKafkaConsumer.
     *
     * @return Kafka Consumer with String key deserializer and String value deserializer
     */
    public KafkaConsumer<String, String> getKafkaConsumer() {
        if (Objects.isNull(kafkaConsumer)) {
            throw new IllegalArgumentException("Kafka consumer instance has not been initialized");
        }
        return kafkaConsumer;
    }
}
