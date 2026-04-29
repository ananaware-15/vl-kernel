/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MessageHolder;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.PartitionQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.CONSUMER_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_WORK_CLASSIFICATION_TAG;

/**
 * Simple implementation of a work queue manager that only uses a single class of work.
 * <p>
 * Created by Alex Stucki on 16Dec2024
 */
public class SimpleWorkQueueManager extends BaseWorkQueueManager  {

    private final WorkClassification simpleWorkClassification;
    public static final String SIMPLE_CLASS_NAME = "SIMPLE_CLASS";
    private final ConcurrentLinkedQueue<TopicPartition> workQueue = new ConcurrentLinkedQueue<>();
    private final Object modifyWorkQueueLock = new Object();

    /**
     * Constructor.
     *
     * @param partitionQueueManager  PartitionQueueManager
     * @param numberOfProcessors     Number of processors to create
     * @param parallelConsumer       Parallel consumer configuration
     * @param vertx                  Vertx instance
     * @param metricRegistry         Default metric registry
     * @param logger                 Context logger
     */
    public SimpleWorkQueueManager(PartitionQueueManager partitionQueueManager, int numberOfProcessors,
                                  ParallelConsumer parallelConsumer, DefaultMetricRegistry metricRegistry,
                                  Vertx vertx, ContextLogger logger) {
        super(partitionQueueManager, Set.of(new WorkClassification(SIMPLE_CLASS_NAME, numberOfProcessors)),
                parallelConsumer, vertx, metricRegistry, logger);
        simpleWorkClassification = new WorkClassification(SIMPLE_CLASS_NAME, numberOfProcessors);
    }

    @Override
    protected void initWorkerQueueSizeMetric(DefaultMetricRegistry metricRegistry,
                                             Set<WorkClassification> workClassifications) {
        vertx.setPeriodic(5000, id -> workClassifications.forEach(workClassification ->
                metricRegistry.summary(this.getClass(), getWorkerQueueSizeMetricName(), List.of(
                                Pair.of(CONSUMER_GROUP_NAME_TAG, partitionQueueManager.getConsumerGroupName()),
                                Pair.of(PC_WORK_CLASSIFICATION_TAG, workClassification.toString())))
                        .record(workQueue.size())));
    }

    @Override
    public Optional<MessageHolder> takeRecord(WorkClassification workClassification) {
        if (isPaused.get()) {
            logger.debug("Work queue is currently paused. No record will be queued for processing");
            return Optional.empty();
        }

        synchronized (modifyWorkQueueLock) {
            TopicPartition topicPartition = workQueue.poll();
            if (Objects.isNull(topicPartition)) {
                return Optional.empty();
            }

            Optional<MessageHolder> record = partitionQueueManager.takeRecord(topicPartition);
            if (record.isPresent()) {
                // to track partitions that are in the middle of processing
                partitionsCurrentlyProcessingMessage.add(topicPartition);
            } else {
                logger.info("Attempted to take a record for partition {}"
                        + " from the partition queue, but no record was found.", topicPartition);
            }

            return record;
        }
    }

    @Override
    protected String getImplementationSpecificStateSnapshot() {
        return ", workQueue=" + snapshotTopicPartitions(workQueue);
    }

    @Override
    public void partitionsRevoked(Set<TopicPartition> revokedPartitions) {
        super.partitionsRevoked(revokedPartitions);
        workQueue.removeIf(revokedPartitions::contains);
    }

    @Override
    protected void queuePartitionForProcessing(KafkaConsumerRecord<String, String> record,
                                               TopicPartition topicPartition) {
        if (canAddToWorkQueue(topicPartition)) {
            synchronized (modifyWorkQueueLock) {
                if (canAddToWorkQueue(topicPartition)) {
                    logger.debug(() -> "Queueing partition " + topicPartition + " for processing.");
                    workQueue.add(topicPartition);
                    return;
                }
            }
        }
        logger.debug(() -> "Skipping the queueing of partition " + topicPartition + " since it's already queued"
                + " or is currently processing a message.");
    }

    /**
     * Determines whether a partition can be added safely to the work queue
     *
     * @param topicPartition Topic partition
     * @return boolean indicating whether the partition can be added to the work queue
     */
    private boolean canAddToWorkQueue(TopicPartition topicPartition) {
        return !workQueue.contains(topicPartition)
                && !partitionsCurrentlyProcessingMessage.contains(topicPartition);
    }

    @Override
    public void clearQueues() {
        super.clearQueues();
        workQueue.clear();
    }

    /**
     * Return the SimpleWorkClassification
     *
     * @return WorkClassification
     */
    public WorkClassification getSimpleWorkClassification() {
        return simpleWorkClassification;
    }
}
