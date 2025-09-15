/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.disposables.Disposable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * Class for managing SQS partition queues.
 * <p>
 * Created by Jackson Powell on 12JUN2025
 */
public class SqsPartitionQueueManager extends PartitionQueueManager {
    private Disposable heartbeatDisposable;
    private int maxMessageProcessingTimeInMins;
    private int heartbeatIntervalInMins;
    private int partitionQueueSize;
    private final TLMessagePipelineManager tlMessagePipelineManager;
    private final AtomicBoolean isPipelineActive = new AtomicBoolean(false);
    private static final int VISIBILITY_TIMEOUT_MIN_MAX = 720;

    /**
     * Construct a new SqsPartitionQueueManager for the given maximum message pipeline manager.
     * Will need to initialize the remaining fields of the base partition queue manager once a pipeline is available.
     *
     * @param pipelineManager Message pipeline manager for the app consuming SQS messages.
     */
    public SqsPartitionQueueManager(TLMessagePipelineManager pipelineManager) {
        super(DefaultMetricRegistry.instance(pipelineManager.getModuleContext()), pipelineManager.getVertx(),
                pipelineManager.getContextLogger());
        this.tlMessagePipelineManager = pipelineManager;
    }

    /**
     * Initialize the SqsPartitionQueueManager for the given message pipeline config
     *
     * @param messagePipelineConfig Message pipeline config
     */
    public void init(ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig) {
        this.maxMessageProcessingTimeInMins = messagePipelineConfig.getParallelConsumer()
                .getMaxMessageProcessingTimeInMins();
        this.partitionQueueSize = messagePipelineConfig.getParallelConsumer().getPartitionQueueSize();
        int maxSize = calculateMaxQueueSize(maxMessageProcessingTimeInMins, partitionQueueSize);
        super.init(maxSize, messagePipelineConfig.getParallelConsumer().getPartitionQueueResumePercentage(),
                messagePipelineConfig.getMessagePipelineName(), Set.copyOf(messagePipelineConfig.getTopicsToPoll()));
        startHeartbeat();
        isPipelineActive.set(true);
    }



    /**
     * Startup the SQS partition queue manager heartbeat to refresh visibility timeout.
     */
    private void startHeartbeat() {
        if (heartbeatDisposable == null || heartbeatDisposable.isDisposed()) {
            this.heartbeatIntervalInMins = getVisibilityTimeoutInMins() / 2;
            heartbeatDisposable = Observable.interval(heartbeatIntervalInMins, TimeUnit.MINUTES, Schedulers.io())
                    .flatMapCompletable(ign -> {
                        if (isPipelineActive.get()) {
                            return refreshVisibilityTimeout().onErrorComplete();
                        } else if (!partitionToQueue.isEmpty()) {
                            return Completable.fromAction(() -> {
                                logger.info("Pipeline with parallel consumer enabled is no longer active, clearing"
                                        + " SQS partition queues");
                                super.clearQueues();
                            });
                        }
                        return Completable.complete();
                    })
                    .subscribeOn(Schedulers.io())
                    .doOnSubscribe(ign -> logger.info("Starting SQS partition queue manager heartbeat with interval"
                            + " {} minutes", heartbeatIntervalInMins))
                    .subscribe();
        } else {
            onConfigChange(maxMessageProcessingTimeInMins, partitionQueueSize);
        }
    }

    /**
     * Stop the partition queue manager when the pod shuts down.
     */
    public void stop() {
        logger.info("Stopping SQS partition queue manager");
        Optional.ofNullable(heartbeatDisposable).ifPresent(Disposable::dispose);
    }

    /**
     * Stop the partition queue manager when the pod shuts down.
     */
    public void onPipelineShutdown() {
        logger.info("Temporarily stopping SQS partition queue manager heartbeat");
        isPipelineActive.set(false);
    }

    /**
     * Restart polling to refresh visibility timeout if there is a new processing timeout.
     *
     * @param newMaxMessageProcessingTimeInMins Processing timeout for latest pipeline config
     * @param newPartitionQueueSize             Partition queue size for latest pipeline config.
     */
    private void onConfigChange(int newMaxMessageProcessingTimeInMins, int newPartitionQueueSize) {
        maxMessageProcessingTimeInMins = newMaxMessageProcessingTimeInMins;
        int newHeartbeatIntervalInMins = getVisibilityTimeoutInMins() / 2;
        if (heartbeatIntervalInMins != newHeartbeatIntervalInMins) {
            stop();
            heartbeatIntervalInMins = newHeartbeatIntervalInMins;
            startHeartbeat();
        }
        partitionQueueSize = newPartitionQueueSize;
        maxSize = calculateMaxQueueSize(maxMessageProcessingTimeInMins, partitionQueueSize);
    }

    /**
     * Get the visibility timeout in minutes for messages waiting in this partition queue.
     *
     * @return Visibility timeout for messages in this pipeline.
     */
    private int getVisibilityTimeoutInMins() {
        return Math.min(VISIBILITY_TIMEOUT_MIN_MAX, maxMessageProcessingTimeInMins * 2);
    }

    /**
     * Calculate the max queue size based on the max amount of time that visibility timeout can be refreshed.
     * Will use the configured partition queue size if less than the max possible based on visibility timeout.
     *
     * @param maxMessageProcessingTimeInMins Max processing time
     * @param partitionQueueSize             Configured partition queue size.
     * @return Max SQS partition queue size.
     */
    private int calculateMaxQueueSize(int maxMessageProcessingTimeInMins, int partitionQueueSize) {
        return Math.min(partitionQueueSize, (VISIBILITY_TIMEOUT_MIN_MAX - 1) / maxMessageProcessingTimeInMins);
    }

    /**
     * Get the max SQS partition queue size.
     *
     * @return Max size for SQS partition queue.
     */
    public int getMaxQueueSize() {
        return this.maxSize;
    }

    /**
     * Get all SQS messages currently stored in partition queues.
     *
     * @return List of kafka consumer records for all SQS messages in partition queues.
     */
    private List<KafkaConsumerRecord<String, String>> collectAllQueuedMessages() {
        List<KafkaConsumerRecord<String, String>> allRecords = new ArrayList<>();
        super.partitionToQueue.values().forEach(holders ->
                allRecords.addAll(holders.stream().map(MessageHolder::getConsumerRecord).collect(Collectors.toList())));
        if (!allRecords.isEmpty()) {
            logger.info("Refreshing visibility timeout for {} messages", allRecords.size());
        }
        return allRecords;
    }

    /**
     * Refresh the visibility timeout for all SQS messages waiting in partition queues before they start processing.
     *
     * @return Completable once the visibility timeout has been refreshed for all received SQS messages.
     */
    private Completable refreshVisibilityTimeout() {
        return tlMessagePipelineManager.getMpfSqsClient()
                .changeMessageVisibilityBatch(collectAllQueuedMessages(), getVisibilityTimeoutInMins());
    }

    @Override
    public Completable seekToLatestOffsets(Set<TopicPartition> partitions) {
        return Completable.complete();
    }

    @Override
    public Optional<TopicPartition> addRecord(KafkaConsumerRecord<String, String> record) {
        TopicPartition topicPartition = new TopicPartition(record.topic(), record.partition());
        ConcurrentLinkedDeque<MessageHolder> queue = partitionToQueue.get(topicPartition);
        if (Objects.isNull(queue)) {
            logger.info("Creating SQS partition queue: {}", topicPartition);
            queue = partitionToQueue.computeIfAbsent(topicPartition, tp -> new ConcurrentLinkedDeque<>());
        }
        MessageHolder messageHolder = new MessageHolder(record);
        queue.add(messageHolder);
        int queueSize = queue.size();
        boolean queueIsAtCapacity = queueSize >= maxSize;
        if (queueIsAtCapacity) {
            logger.debug(() -> "Queue for partition " + topicPartition + " has reached size of " + queueSize
                    + " which is greater than or equal to max size of " + maxSize);
            partitionIdleRefMap.computeIfAbsent(topicPartition, tp -> new AtomicReference<>())
                    .compareAndSet(null, Timer.start());
        }
        return queueIsAtCapacity ? Optional.of(topicPartition) : Optional.empty();
    }
}