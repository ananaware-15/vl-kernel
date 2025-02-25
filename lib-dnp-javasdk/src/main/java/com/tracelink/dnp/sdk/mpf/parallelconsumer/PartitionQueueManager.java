/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;

import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * Class responsible for managing partition queues and signaling backpressure to the consumer to pause or resume
 * processing.
 * <p>
 * Created by Alex Stucki on 16DEC2024
 */
public class PartitionQueueManager {
    private final Map<TopicPartition, ConcurrentLinkedDeque<KafkaConsumerRecord<String, String>>> partitionToQueue =
            new ConcurrentHashMap<>();
    private final int maxSize;
    private final int queueResumeThreshold;
    private final ContextLogger logger;

    /**
     * Construct a new PartitionQueueManager with the given maximum queue size and resume percentage.
     *
     * @param maxSize                           Maximum size of each queue
     * @param partitionQueueResumePercentage    Percentage of queue size at which to resume processing
     * @param contextLogger                     Context Logger
     */
    public PartitionQueueManager(int maxSize, int partitionQueueResumePercentage, ContextLogger contextLogger) {
        this.maxSize = maxSize;
        this.queueResumeThreshold = (int) Math.floor(maxSize * partitionQueueResumePercentage / 100.00);
        this.logger = contextLogger;
        this.logger.debug("PartitionQueueManager constructed with maxSize of {} and partitionQueueResumePercentage"
                + " of {}. Calculated queueResumeThreshold is {} records", maxSize, partitionQueueResumePercentage,
                queueResumeThreshold);
    }

    /**
     * Add queues for the given topic partitions.
     *
     * @param topicPartitions   Set of TopicPartition to add queues for
     */
    public void partitionsAssigned(Set<TopicPartition> topicPartitions) {
        for (TopicPartition topicPartition: topicPartitions) {
            partitionToQueue.computeIfAbsent(topicPartition, tp -> new ConcurrentLinkedDeque<>());
        }
    }

    /**
     * Remove queues for the revoked topic partitions.
     *
     * @param revokedPartitions Partitions to remove queues for
     */
    public void partitionsRevoked(Set<TopicPartition> revokedPartitions) {
        revokedPartitions.forEach(partitionToQueue::remove);
    }

    /**
     * Add a record to a partition queue. If the queue is full, The TopicPartition is returned.
     * Otherwise, an empty Optional is returned.
     *
     * @param record    Record to add to queue
     * @return Optional of TopicPartition if queue is full, otherwise, an empty Optional is returned.
     */
    public Optional<TopicPartition> addRecord(KafkaConsumerRecord<String, String> record) {
        TopicPartition topicPartition = new TopicPartition(record.topic(), record.partition());
        ConcurrentLinkedDeque<KafkaConsumerRecord<String, String>> queue = partitionToQueue.get(topicPartition);
        if (Objects.isNull(queue)) {
            logger.warn("Attempted to add record to unassigned partition queue: {}", topicPartition);
            return Optional.empty();
        }
        queue.add(record);
        int queueSize = queue.size();
        boolean queueIsAtCapacity = queueSize >= maxSize;
        if (queueIsAtCapacity) {
            logger.debug(() -> "Queue for partition " + topicPartition + " has reached size of " + queueSize
                    + " which is greater than or equal to max size of " + maxSize);
        }
        return queueIsAtCapacity ? Optional.of(topicPartition) : Optional.empty();
    }

    /**
     * Adds the given record to the front of the partition queue to reprocess it.
     *
     * @param record Record to reprocess
     * @return TopicPartition of the queue the record was added to the front of.
     *         Empty optional if partition is no longer assigned.
     */
    public Optional<TopicPartition> reprocessRecord(KafkaConsumerRecord<String, String> record) {
        TopicPartition topicPartition = new TopicPartition(record.topic(), record.partition());
        ConcurrentLinkedDeque<KafkaConsumerRecord<String, String>> queue = partitionToQueue.get(topicPartition);
        if (Objects.isNull(queue)) {
            logger.warn("Attempted to add record to unassigned partition queue: {}", topicPartition);
            return Optional.empty();
        }
        queue.addFirst(record);
        return Optional.of(topicPartition);
    }

    /**
     * Take the next record from a partition queue if one exists.
     *
     * @param topicPartition    Partition to take record from
     * @return Optional of Kafka Record
     */
    public Optional<KafkaConsumerRecord<String, String>> takeRecord(TopicPartition topicPartition) {
        ConcurrentLinkedDeque<KafkaConsumerRecord<String, String>> queue = partitionToQueue.get(topicPartition);
        if (Objects.isNull(queue)) {
            return Optional.empty();
        }

        return queue.isEmpty() ? Optional.empty() : Optional.ofNullable(queue.poll());
    }

    /**
     * Peek at the next record in a partition queue without removing it from the queue.
     *
     * @param topicPartition    Partition to peek
     * @return Optional of Kafka Record
     */
    public Optional<KafkaConsumerRecord<String, String>> peekRecord(TopicPartition topicPartition) {
        ConcurrentLinkedDeque<KafkaConsumerRecord<String, String>> queue = partitionToQueue.get(topicPartition);
        if (Objects.isNull(queue)) {
            logger.debug(() -> "No Record available for " + topicPartition);
            return Optional.empty();
        }

        return queue.isEmpty() ? Optional.empty() : Optional.ofNullable(queue.peek());
    }

    /**
     * Return the set of assigned partitions
     *
     * @return Set of partitions assigned to this consumer instacne
     */
    public Set<TopicPartition> getAssignedPartitions() {
        return new HashSet<>(partitionToQueue.keySet());
    }

    /**
     * Determine if this consumer instance is assigned a partition or not.
     *
     * @param topicPartition Partition to check for assignment
     * @return true if assigned, false otherwise
     */
    public boolean isPartitionAssigned(TopicPartition topicPartition) {
        return partitionToQueue.containsKey(topicPartition);
    }

    /**
     * Indicates whether the partition queue has been emptied below the threshold to continue the partition.
     *
     * @param topicPartition TopicPartition that owns the queue
     * @return true if the queue exists and is under the threshold, false otherwise
     */
    public boolean canContinueQueue(TopicPartition topicPartition) {
        ConcurrentLinkedDeque queue = partitionToQueue.get(topicPartition);

        if (Objects.isNull(queue)) {
            logger.warn("PartitionQueueManager does not have a queue for partition {}. Queue cannot be continued",
                    topicPartition);
            return false;
        }

        int queueSize = queue.size();
        boolean canContinueQueue = queueSize <= queueResumeThreshold;
        if (canContinueQueue) {
            logger.debug(() -> "Queue for partition " + topicPartition + " has been reduced to size of " + queueSize
                    + " which is equal to or less than the resume threshold of " + queueResumeThreshold);
        }
        return canContinueQueue;
    }

    protected int getQueueResumeThreshold() {
        return queueResumeThreshold;
    }

    /**
     * Clear all partition queues.
     */
    public void clearQueues() {
        partitionToQueue.clear();
    }
}
