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
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.CONSUMER_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_WORKER_QUEUE_SIZE;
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

    /**
     * Constructor.
     *
     * @param partitionQueueManager     PartitionQueueManager
     * @param numberOfProcessors        Number of processors to create
     * @param workQueuePollingDelayMs   Polling delay when queue is empty
     * @param waitCycleIntervalMs       Polling delay after record is memory throttled and being retried with wait cycle
     * @param vertx                     Vertx instance
     * @param metricRegistry            Default metric registry
     * @param logger                    Context logger
     */
    public SimpleWorkQueueManager(PartitionQueueManager partitionQueueManager, int numberOfProcessors,
                                  long workQueuePollingDelayMs, DefaultMetricRegistry metricRegistry,
                                  long waitCycleIntervalMs, Vertx vertx, ContextLogger logger) {
        super(partitionQueueManager, Map.of(SIMPLE_CLASS_NAME,
                        new WorkClassification(SIMPLE_CLASS_NAME, numberOfProcessors)),
                workQueuePollingDelayMs, waitCycleIntervalMs, vertx, metricRegistry, logger);
        simpleWorkClassification = new WorkClassification(SIMPLE_CLASS_NAME, numberOfProcessors);
    }

    @Override
    protected void initWorkerQueueSizeMetric(DefaultMetricRegistry metricRegistry,
                                             Map<String, WorkClassification> workClassifications) {
        vertx.setPeriodic(5000, id -> workClassifications.values().forEach(workClassification ->
                metricRegistry.summary(this.getClass(), PC_WORKER_QUEUE_SIZE, List.of(
                                Pair.of(CONSUMER_GROUP_NAME_TAG, partitionQueueManager.getConsumerGroupName()),
                                Pair.of(PC_WORK_CLASSIFICATION_TAG, workClassification.toString())))
                        .record(workQueue.size())));
    }

    @Override
    public Optional<KafkaConsumerRecord<String, String>> takeRecord(WorkClassification workClassification) {
        if (isPaused.get()) {
            logger.debug("Work queue is currently paused. No record will be queued for processing");
            return Optional.empty();
        }
        return Optional.ofNullable(workQueue.poll()).flatMap(partitionQueueManager::takeRecord);
    }

    @Override
    public void partitionsRevoked(Set<TopicPartition> revokedPartitions) {
        workQueue.removeIf(revokedPartitions::contains);
        revokedPartitions.forEach((topicPartition) -> {
            if (partitionToWaitCycleTimerId.containsKey(topicPartition)) {
                long timerId = partitionToWaitCycleTimerId.remove(topicPartition);
                vertx.cancelTimer(timerId);
            }
            partitionsNotProcessing.remove(topicPartition);
        });
    }

    @Override
    protected void queuePartitionForProcessing(KafkaConsumerRecord<String, String> record,
                                               TopicPartition topicPartition) {
        logger.debug(() -> "Queueing partition " + topicPartition + " for processing.");
        workQueue.add(topicPartition);
    }

    @Override
    public void clearQueues() {
        workQueue.clear();
        partitionToWaitCycleTimerId.forEach((topicPartition, timerId) -> vertx.cancelTimer(timerId));
        partitionToWaitCycleTimerId.clear();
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
