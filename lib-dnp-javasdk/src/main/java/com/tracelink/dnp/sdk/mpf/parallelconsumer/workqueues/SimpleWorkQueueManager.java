/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues;

import com.tracelink.dnp.sdk.mpf.parallelconsumer.PartitionQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;

import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * Simple implementation of a work queue manager that only uses a single class of work.
 *
 * Created by Alex Stucki on 16Dec2024
 */
public class SimpleWorkQueueManager extends BaseWorkQueueManager  {

    public static final String DEFAULT_WORK_CLASSIFICATION = "DEFAULT_CLASS";
    private final ConcurrentLinkedQueue<TopicPartition> workQueue = new ConcurrentLinkedQueue<>();

    public SimpleWorkQueueManager(PartitionQueueManager partitionQueueManager, int numberOfProcessors) {
        super(partitionQueueManager, Set.of(new WorkClassification(DEFAULT_WORK_CLASSIFICATION, numberOfProcessors)));
    }

    @Override
    public Optional<KafkaConsumerRecord<String, String>> takeRecord(String workClassification) {
        return Optional.ofNullable(workQueue.poll()).flatMap(partitionQueueManager::takeRecord);
    }

    @Override
    public void partitionsRevoked(Set<TopicPartition> revokedPartitions) {
        workQueue.removeIf(revokedPartitions::contains);
    }

    @Override
    protected void queuePartitionForProcessing(KafkaConsumerRecord<String, String> record,
                                               TopicPartition topicPartition) {
        workQueue.add(topicPartition);
    }
}
