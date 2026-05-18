/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.offsetmanagement.OffsetManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.BaseWorkQueueManager;
import io.vertx.kafka.client.common.TopicPartition;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Class responsible for managing notifications to parallel consumer components about partition rebalancing.
 * <p>
 * Created by Alex Stucki on 19Dec2024
 */
public class RebalanceNotifier {

    private final PartitionQueueManager partitionQueueManager;
    private final ProcessingManager processingManager;
    private final OffsetManager offsetManager;
    private final BaseWorkQueueManager workQueueManager;
    private final ParallelKafkaConsumer parallelKafkaConsumer;
    private final Set<TopicPartition> currentlyAssignedPartitions = ConcurrentHashMap.newKeySet();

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
     * Callback used by Kafka consumer to notify components of assigned partitions.
     * If partitions are assigned which components already believe to be assigned, they will first be notified
     * that the partitions were revoked before notifying them that they have been reassigned.
     *
     * @param assignedPartitions Set of assigned partitions
     */
    public void onPartitionsAssigned(Set<TopicPartition> assignedPartitions) {
        Set<TopicPartition> overlappingAssignedPartitions = new HashSet<>(assignedPartitions);
        overlappingAssignedPartitions.retainAll(currentlyAssignedPartitions);

        if (!overlappingAssignedPartitions.isEmpty()
                && MPFConfigRetriever.getInstance().revokeBeforeReassigningPartitionToSameConsumer()) {
            notifyPartitionsRevoked(overlappingAssignedPartitions);
        }

        notifyPartitionsAssigned(assignedPartitions);
    }

    /**
     * Callback used by Kafka consumer to notify components of revoked partitions.
     *
     * @param revokedPartitions Set of revoked partitions
     */
    public void onPartitionsRevoked(Set<TopicPartition> revokedPartitions) {
        notifyPartitionsRevoked(revokedPartitions);
    }

    /**
     * Notify components of assigned partitions.
     *
     * @param assignedPartitions Set of assigned partitions
     */
    private void notifyPartitionsAssigned(Set<TopicPartition> assignedPartitions) {
        offsetManager.partitionsAssigned(assignedPartitions);
        partitionQueueManager.partitionsAssigned(assignedPartitions);
        workQueueManager.assignPartitions(assignedPartitions);
        processingManager.startProcessing(workQueueManager.getProcessorClassifications());
        currentlyAssignedPartitions.addAll(assignedPartitions);
    }

    /**
     * Notify components of revoked partitions.
     *
     * @param revokedPartitions Set of revoked partitions
     */
    private void notifyPartitionsRevoked(Set<TopicPartition> revokedPartitions) {
        offsetManager.partitionsRevoked(revokedPartitions);
        parallelKafkaConsumer.partitionsRevoked(revokedPartitions);
        partitionQueueManager.partitionsRevoked(revokedPartitions);
        workQueueManager.partitionsRevoked(revokedPartitions);
        processingManager.partitionsRevoked(revokedPartitions);
        currentlyAssignedPartitions.removeAll(revokedPartitions);
    }
}
