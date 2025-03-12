/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.TLLauncher;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.kafka.TLKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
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
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * Responsible for Kafka Consumer creation and polling Kafka for messages.
 *
 * Created by Alex Stucki on 20DEC2024
 */
public class ParallelKafkaConsumer implements TLKafkaConsumer {

    private final Set<TopicPartition> pausedPartitions = new ConcurrentHashSet<>();
    private final ContextLogger logger;
    private final PartitionQueueManager partitionQueueManager;
    private final ActionFetchAppMessageInfoMessagePipelineTypeDef config;
    private final ParallelConsumer parallelConsumerConfig;
    private static final int DEFAULT_SESSION_TIMEOUT_MS = 45000;
    private final Vertx vertx;
    private final AtomicBoolean isShuttingDown = new AtomicBoolean(false);
    private final AtomicBoolean isConsumerPaused = new AtomicBoolean(true);
    private final AtomicBoolean isConsumerClosed = new AtomicBoolean(false);
    private final AtomicBoolean doesConsumerNeedRestart = new AtomicBoolean(false);
    private final TLMessagePipeline messagePipeline;
    private final MPFKafkaClient mpfKafkaClient;
    private final AtomicLong numConsecutiveHealthCheckFailures = new AtomicLong(0);
    private final AtomicLong lastPollTimeEpochMs = new AtomicLong(0);
    private final long healthCheckPollIntervalMs;
    private final long healthCheckFailureThresholdMs;
    private static final int HEALTH_CHECK_FAILURE_COUNT_LIVENESS_THRESHOLD = 5;
    private static final int PAUSE_RESUME_FAILURE_THRESHOLD = 3;
    private long healthCheckTimerId;
    private long pollTimerId;
    private final Map<TopicPartition, Integer> partitionFailureCount = new ConcurrentHashMap<>();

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
    }

    /**
     * Initialize the Kafka consumer with the given bootstrap server address. Subscribe to topics and begin poll cycle.
     *
     * @return Single of created KafkaConsumer
     */
    @Override
    public Completable init() {
        return MPFConfigRetriever.getInstance().getKafkaBootstrapServerAddress()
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
                    isConsumerPaused.set(true);
                    isConsumerClosed.set(false);
                });
    }

    @Override
    public Completable startPoll(boolean isAppStarted) {
        return Completable.fromAction(() -> {
            if ((isAppStarted || PropertiesUtils.isLocal()) && isConsumerPaused.compareAndSet(true, false)) {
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
            isShuttingDown.set(true);
            logger.info("Parallel consumer polling has stopped");
        });
    }

    @Override
    public boolean isShuttingDown() {
        return isShuttingDown.get();
    }

    @Override
    public Completable pauseMessageConsumption() {
        // No pause needed as consumer will pause itself when the queues reach the size limit
        return Completable.complete();
    }

    @Override
    public Completable resumeMessageConsumption() {
        return Single.fromCallable(mpfKafkaClient::isConsumerNull)
                .flatMapCompletable(consumerIsNull -> {
                    if (consumerIsNull) {
                        logger.debug(() -> "Resuming message consumption. Consumer is null and will be recreated");
                        return init().andThen(Completable.defer(() -> startPoll(true)));
                    } else if (isConsumerPaused.get()) {
                        logger.debug(() -> "Resuming message consumption. Consumer will seek to the latest offset and "
                                + "resume");
                        return mpfKafkaClient.seekOffsetsAndResume().andThen(Completable.defer(() -> startPoll(true)));
                    } else {
                        logger.debug(() -> "The consumer has already resumed");
                        return Completable.complete();
                    }
                });
    }

    @Override
    public Single<Boolean> isMessageConsumptionPaused() {
        return Single.just(isConsumerPaused.get());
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
    }

    /**
     * Poll Kafka records and add them to the partition queue. If the partition queue is full, pause the partition.
     * After the poll cycle, check all paused partitions and resume them if necessary.
     */
    private void poll() {
        Single.fromCallable(isShuttingDown::get)
                .flatMapCompletable(shuttingDown -> {
                    if (shuttingDown) {
                        return Completable.complete();
                    }
                    return mpfKafkaClient.poll(Duration.ofMillis(parallelConsumerConfig.getConsumerPollIntervalMs()))
                            .doOnSuccess(records -> {
                                lastPollTimeEpochMs.set(MessageUtils.getTimeNow());
                                logger.debug(() -> "Polled " + records.size() + " records from Kafka");
                            })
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
                                    .andThen(Completable.defer(() -> {
                                        if (doesConsumerNeedRestart.get()) {
                                            return closeAndRecreateConsumer();
                                        }
                                        if (records.isEmpty()) {
                                            return Completable.fromAction(this::pollWithDelay);
                                        } else {
                                            return Completable.fromAction(this::poll);
                                        }
                                    })))
                            .onErrorComplete(err -> {
                                logger.error("Error polling Kafka records", err);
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
                        // TODO TL-59798 increment failed health check counter.
                        logger.warn("Kafka consumer is null. This MPF consumer has failed its"
                                        + " health check {} times in a row. Recreating the kafka consumer.",
                                numConsecutiveHealthCheckFailures.incrementAndGet());
                        return init().andThen(Completable.defer(() -> startPoll(true)));
                    }
                    long timeSinceLastPollMs = MessageUtils.getTimeNow() - lastPollTimeEpochMs.get();
                    if (timeSinceLastPollMs >= healthCheckFailureThresholdMs) {
                        // TODO TL-59798 increment failed health check counter.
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
                            doesConsumerNeedRestart.set(true);
                            return closeAndRecreateConsumer();
                        }
                    } else {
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
        doesConsumerNeedRestart.set(true);
    }

    /**
     * Close and then recreate the Kafka Consumer.
     *
     * @return Completable
     */
    private Completable closeAndRecreateConsumer() {
        return closeKafkaConsumer()
                .onErrorComplete()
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
            return isConsumerClosed.compareAndSet(false, true);
        }).flatMapCompletable(doClose -> {
            if (!doClose) {
                logger.info("Kafka consumer is already closed.");
                return Completable.complete();
            } else {
                return mpfKafkaClient.closeKafkaConsumer()
                        .doOnComplete(() -> logger.info("Consumer closed successfully"))
                        .doOnError(err -> {
                            logger.info("Consumer failed to close", err);
                            isConsumerClosed.set(false);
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
        if (isShuttingDown.get()) {
            return Completable.complete();
        }
        if (doesConsumerNeedRestart.compareAndSet(true, false)) {
            return init().andThen(Completable.defer(() -> startPoll(true)));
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
}
