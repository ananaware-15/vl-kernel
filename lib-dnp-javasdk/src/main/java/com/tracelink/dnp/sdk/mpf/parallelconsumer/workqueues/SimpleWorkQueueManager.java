/*
 * Copyright (C) 2024. TraceLink Inc.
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

import java.util.Optional;
import java.util.Set;

/**
 * Simple implementation of a work queue manager that only uses a single class of work.
 *
 * Created by Alex Stucki on 16Dec2024
 */
public class SimpleWorkQueueManager extends BaseWorkQueueManager  {

    private final WorkClassification simpleWorkClassification;
    public static final String SIMPLE_CLASS_NAME = "SIMPLE_CLASS";

    /**
     * Constructor.
     *
     * @param partitionQueueManager     PartitionQueueManager
     * @param numberOfProcessors        Number of processors to create
     * @param workQueuePollingDelayMs   Polling delay when queue is empty
     * @param vertx                     Vertx instance
     * @param metricRegistry            Default metric registry
     * @param logger                    Context logger
     */
    public SimpleWorkQueueManager(PartitionQueueManager partitionQueueManager, int numberOfProcessors,
                                  long workQueuePollingDelayMs, Vertx vertx, DefaultMetricRegistry metricRegistry,
                                  ContextLogger logger) {
        super(partitionQueueManager, Set.of(new WorkClassification(SIMPLE_CLASS_NAME, numberOfProcessors)),
                workQueuePollingDelayMs, vertx, metricRegistry, logger);
        simpleWorkClassification = new WorkClassification(SIMPLE_CLASS_NAME, numberOfProcessors);
        initRecordMetricTimer(vertx, simpleWorkClassification);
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
