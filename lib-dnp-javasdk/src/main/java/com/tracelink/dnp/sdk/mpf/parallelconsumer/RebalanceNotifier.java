/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.sdk.mpf.parallelconsumer.offsetmanagement.OffsetManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.BaseWorkQueueManager;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.kafka.client.common.TopicPartition;

import java.util.Set;

/**
 * Class responsible for managing notifications to parallel consumer components about partition rebalancing.
 *
 * Created by Alex Stucki on 19Dec2024
 */
public class RebalanceNotifier {

    private final PartitionQueueManager partitionQueueManager;
    private final ProcessingManager processingManager;
    private final OffsetManager offsetManager;
    private final BaseWorkQueueManager workQueueManager;
    private final ParallelKafkaConsumer parallelKafkaConsumer;

    /**
     * Constructor for the rebalance listener.
     *
     * @param partitionQueueManager Partition Queue Manager
     * @param workQueueManager      Work Queue Manager
     * @param processingManager     Processing Manager
     * @param offsetManager         Offset Manager
     * @param parallelKafkaConsumer Parallel Kafka Consumer
     */
    public RebalanceNotifier(PartitionQueueManager partitionQueueManager, BaseWorkQueueManager workQueueManager,
                             ProcessingManager processingManager, OffsetManager offsetManager,
                             ParallelKafkaConsumer parallelKafkaConsumer) {
        this.partitionQueueManager = partitionQueueManager;
        this.workQueueManager = workQueueManager;
        this.processingManager = processingManager;
        this.offsetManager = offsetManager;
        this.parallelKafkaConsumer = parallelKafkaConsumer;
    }

    /**
     * Notify components of assigned partitions.
     *
     * @param assignedPartitions Set of assigned partitions
     */
    public void onPartitionsAssigned(Set<TopicPartition> assignedPartitions) {
        Single.just(assignedPartitions)
                .doOnSuccess(partitions -> {
                    offsetManager.partitionsAssigned(assignedPartitions);
                    partitionQueueManager.partitionsAssigned(assignedPartitions);
                    workQueueManager.assignPartitions(assignedPartitions);
                    processingManager.startProcessing(workQueueManager.getProcessorClassifications());
                })
                .subscribeOn(Schedulers.io())
                .subscribe();
    }

    /**
     * Notify components of revoked partitions.
     *
     * @param revokedPartitions Set of revoked partitions
     */
    public void onPartitionsRevoked(Set<TopicPartition> revokedPartitions) {
        Single.just(revokedPartitions)
                .doOnSuccess(partitions -> {
                    offsetManager.partitionsRevoked(revokedPartitions);
                    parallelKafkaConsumer.partitionsRevoked(revokedPartitions);
                    partitionQueueManager.partitionsRevoked(revokedPartitions);
                    workQueueManager.partitionsRevoked(revokedPartitions);
                    processingManager.partitionsRevoked(revokedPartitions);
                })
                .subscribeOn(Schedulers.io())
                .subscribe();
    }
}
