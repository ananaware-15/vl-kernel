/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.PartitionQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import io.reactivex.Observable;
import io.reactivex.disposables.Disposable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.ConcurrentHashSet;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Map;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.CONSUMER_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_WORKER_QUEUE_SIZE_GAUGE;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_WORK_CLASSIFICATION_TAG;

/*
 * Base class for work queue managers.
 *
 * Created by Alex Stucki on 16DEC2024
 */
public abstract class BaseWorkQueueManager {

    protected final PartitionQueueManager partitionQueueManager;
    protected final Set<TopicPartition> partitionsNotProcessing = new ConcurrentHashSet<>();
    protected final Map<TopicPartition, Long> partitionToWaitCycleTimerId = new ConcurrentHashMap<>();
    protected final ContextLogger logger;
    private final Set<WorkClassification> workClassifications;
    private final long workQueuePollingDelayMs;
    private final long waitCycleIntervalMs;
    private Disposable partitionsNotProcessingDisposable;
    protected final AtomicBoolean isPaused = new AtomicBoolean(false);
    protected final Vertx vertx;
    private final DefaultMetricRegistry metricRegistry;
    protected final ConcurrentLinkedQueue<TopicPartition> workQueue = new ConcurrentLinkedQueue<>();

    protected BaseWorkQueueManager(PartitionQueueManager partitionQueueManager,
                                   Set<WorkClassification> workClassifications,
                                   long workQueuePollingDelayMs,
                                   long waitCycleIntervalMs,
                                   Vertx vertx,
                                   DefaultMetricRegistry metricRegistry,
                                   ContextLogger logger) {
        this.partitionQueueManager = partitionQueueManager;
        this.workClassifications = workClassifications;
        this.workQueuePollingDelayMs = workQueuePollingDelayMs;
        this.waitCycleIntervalMs = waitCycleIntervalMs;
        this.vertx = vertx;
        this.metricRegistry = metricRegistry;
        this.logger = logger;
    }

    protected void initWorkerQueueSizeGauge(WorkClassification workClassification) {
        metricRegistry.gauge(this.getClass(), PC_WORKER_QUEUE_SIZE_GAUGE, workQueue, ConcurrentLinkedQueue::size,
                List.of(Pair.of(CONSUMER_GROUP_NAME_TAG, partitionQueueManager.getConsumerGroupName()),
                        Pair.of(PC_WORK_CLASSIFICATION_TAG, workClassification.toString())));
    }

    /**
     * Take the next record from the work queue for the given work classification if one is available.
     *
     * @param workClassification Work classification for which to take the record
     * @return Optional Kafka record
     */
    public abstract Optional<KafkaConsumerRecord<String, String>> takeRecord(WorkClassification workClassification);

    /**
     * Clear work queues of revoked partitions
     *
     * @param revokedPartitions Set of revoked partitions
     */
    public abstract void partitionsRevoked(Set<TopicPartition> revokedPartitions);

    /**
     * Queue the next record from a partition for processing.
     *
     * @param record            Next record in partition
     * @param topicPartition    TopicPartition of the record
     */
    protected abstract void queuePartitionForProcessing(KafkaConsumerRecord<String, String> record,
                                                        TopicPartition topicPartition);

    /**
     * Queue a partition for processing after it has been removed from the partitions not processing set.
     *
     * @param record Next record in partition.
     */
    private void queuePartitionForProcessing(KafkaConsumerRecord<String, String> record) {
        TopicPartition topicPartition = new TopicPartition(record.topic(), record.partition());
        partitionsNotProcessing.remove(topicPartition);
        queuePartitionForProcessing(record, topicPartition);
    }

    /**
     * Pause giving work to the processing manager.
     */
    public void pauseWorkQueues() {
        logger.debug(() -> "Pausing work queues");
        isPaused.set(true);
    }

    /**
     * Resume giving work to the processing manager.
     */
    public void resumeWorkQueues() {
        logger.debug(() -> "Resuming work queues");
        isPaused.set(false);
    }

    /**
     * Clear work queues.
     */
    public abstract void clearQueues();

    /**
     * Assign partitions for the WorkQueueManager to poll. Each partition must first be checked for a lock before
     * being queued for processing
     *
     * @param topicPartitions Set of TopicPartitions to poll
     */
    public void assignPartitions(Set<TopicPartition> topicPartitions) {
        partitionsNotProcessing.addAll(topicPartitions);
        if (isPartitionPollingPaused()) {
            pollPartitionsNotProcessing();
        }
    }

    /**
     * Report processing completed for a record. Check the partition queue for another message, and then call child
     * class for queueing logic if one is present. If no record is available, add the partition to the partitions not
     * polling set, and begin polling if it is not already.
     *
     * @param record Record that has been processed
     */
    public void onCompletedProcessing(KafkaConsumerRecord<String, String> record) {
        TopicPartition topicPartition = new TopicPartition(record.topic(), record.partition());
        Optional<KafkaConsumerRecord<String, String>> recordOptional = peekPartition(topicPartition);
        if (recordOptional.isPresent()) {
            queuePartitionForProcessing(recordOptional.get(), topicPartition);
        } else {
            if (partitionQueueManager.isPartitionAssigned(topicPartition)) {
                logger.debug(() -> "No more records in partition " + topicPartition
                        + ". Partition will be polled until records are available");
                partitionsNotProcessing.add(topicPartition);
                if (isPartitionPollingPaused()) {
                    logger.debug(() -> "Partition polling was paused. Resuming partition polling...");
                    pollPartitionsNotProcessing();
                }
            }
        }
    }

    /**
     * Report that processing was memory throttled for a record. Queue the record back at the front of its partition
     * queue. Delay polling the partition for more work based on the pipeline's waitCycleIntervalMs.
     *
     * @param record Record that was memory throttled.
     */
    public void onThrottledProcessing(KafkaConsumerRecord<String, String> record) {
        Optional<TopicPartition> partitionOptional = partitionQueueManager.reprocessRecord(record);
        if (partitionOptional.isPresent()) {
            logger.info("Topic {} partition {} encountered wait cycle for offset {}. Will re-poll the record after "
                    + "{} ms", record.topic(), record.partition(), record.offset(), waitCycleIntervalMs);
            TopicPartition partition = partitionOptional.get();
            partitionToWaitCycleTimerId.put(partition,
                    vertx.setTimer(waitCycleIntervalMs, ign -> {
                        partitionToWaitCycleTimerId.remove(partition);
                        onCompletedProcessing(record);
                    }));
        } else {
            logger.info("Topic {} partition {} encountered wait cycle for offset {}. Partition is no longer assigned "
                    + "and so record will be re-processed by another consumer",
                    record.topic(), record.partition(), record.offset(), waitCycleIntervalMs);
        }
    }

    /**
     * Returns the set of classes of work associated with this WorkQueueManager.
     *
     * @return Set of WorkClassification subclasses
     */
    public Set<WorkClassification> getProcessorClassifications() {
        return workClassifications;
    }

    /**
     * Poll partitions that do not contain work.
     */
    private void pollPartitionsNotProcessing() {
        partitionsNotProcessingDisposable = Observable.interval(workQueuePollingDelayMs, TimeUnit.MILLISECONDS)
                .takeWhile(interval -> !partitionsNotProcessing.isEmpty())
                .doOnEach(interval -> logger.debug(() -> "Polling paused partitions for work. Currently there are "
                        + partitionsNotProcessing.size() + " partitions not processing"))
                .flatMap(tick -> Observable.fromIterable(partitionsNotProcessing))
                .map(this::peekPartition)
                .filter(Optional::isPresent)
                .doOnEach(recordOptional -> {
                    if (Objects.nonNull(recordOptional) && Objects.nonNull(recordOptional.getValue())) {
                        queuePartitionForProcessing(recordOptional.getValue().get());
                    }
                })
                .subscribeOn(Schedulers.io())
                .doOnComplete(() -> logger.debug(() -> "Polling of paused partitions completed"))
                .doOnError(error -> {
                    long delayMs = workQueuePollingDelayMs * 5;
                    logger.error("Error polling partitions not processing. "
                            + "Polling will be attempted after a delay of " + delayMs + " ms", error);
                    vertx.setTimer(delayMs, timerId -> pollPartitionsNotProcessing());
                })
                .subscribe();
    }

    /**
     * Check if the partitionsNotProcessing Disposable is active.
     *
     * @return True if polling is paused, else false
     */
    private boolean isPartitionPollingPaused() {
        return Objects.isNull(partitionsNotProcessingDisposable) || partitionsNotProcessingDisposable.isDisposed();
    }

    /**
     * Peek at the next record in a partition queue.
     *
     * @param topicPartition Partition to peek
     * @return Optional Kafka record
     */
    private Optional<KafkaConsumerRecord<String, String>> peekPartition(TopicPartition topicPartition) {
        return partitionQueueManager.peekRecord(topicPartition);
    }
}
