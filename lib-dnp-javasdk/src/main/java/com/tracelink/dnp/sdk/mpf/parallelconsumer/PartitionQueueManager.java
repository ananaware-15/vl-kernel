/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.ActionFetchMessageTopicMessageTopicTypeDef;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.CONSUMER_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PARTITION_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_PARTITION_PAUSE_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_PARTITION_QUEUE_SIZE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;

/**
 * Class responsible for managing partition queues and signaling backpressure to the consumer to pause or resume
 * processing.
 * <p>
 * Created by Alex Stucki on 16DEC2024
 */
public class PartitionQueueManager {
    protected final Map<TopicPartition, ConcurrentLinkedDeque<KafkaConsumerRecord<String, String>>> partitionToQueue =
            new ConcurrentHashMap<>();
    // Map of kafka topics to map of start indexes to partition group name
    private final Map<String, TreeMap<Integer, String>> topicPartitionGroupNameMap = new HashMap<>();
    private final Map<TopicPartition, Long> partitionToLatestOffset = new ConcurrentHashMap<>();
    protected int maxSize;
    private int queueResumeThreshold;
    private String consumerGroupName;
    private MPFKafkaClient mpfKafkaClient;
    private final DefaultMetricRegistry metricRegistry;
    protected final ContextLogger logger;
    protected final Map<TopicPartition, AtomicReference<Timer.Sample>> partitionIdleRefMap = new ConcurrentHashMap<>();

    /**
     * Construct a new PartitionQueueManager with the given maximum queue size and resume percentage.
     *
     * @param maxSize                        Maximum size of each queue
     * @param partitionQueueResumePercentage Percentage of queue size at which to resume processing
     * @param consumerGroupName              Consumer group name
     * @param mpfKafkaClient                 MPF Kafka client
     * @param metricRegistry                 Default metric registry
     * @param topicsToPoll                   Topics that consumer group is polling
     * @param vertx                          Vertx
     * @param contextLogger                  Context Logger
     */
    public PartitionQueueManager(int maxSize, int partitionQueueResumePercentage, String consumerGroupName,
                                 MPFKafkaClient mpfKafkaClient, DefaultMetricRegistry metricRegistry,
                                 Set<String> topicsToPoll, Vertx vertx, ContextLogger contextLogger) {
        this.maxSize = maxSize;
        this.queueResumeThreshold = (int) Math.floor(maxSize * partitionQueueResumePercentage / 100.00);
        this.metricRegistry = metricRegistry;
        this.consumerGroupName = consumerGroupName;
        this.mpfKafkaClient = mpfKafkaClient;
        this.logger = contextLogger;
        this.logger.debug("PartitionQueueManager constructed with maxSize of {} and partitionQueueResumePercentage"
                + " of {}. Calculated queueResumeThreshold is {} records", maxSize, partitionQueueResumePercentage,
                queueResumeThreshold);
        initializePartitionGroupNameMap(topicsToPoll);
        initMetricPeriodic(vertx);
    }

    /**
     * Construct a skeleton PartitionQueueManager with the given metric registry, vertx, and logger.
     * PartitionQueueManager will need to be initialized with the remaining fields before it can be used.
     *
     * @param metricRegistry Default metric registry
     * @param vertx          Vertx
     * @param contextLogger  Context Logger
     */
    protected PartitionQueueManager(DefaultMetricRegistry metricRegistry, Vertx vertx, ContextLogger contextLogger) {
        this.metricRegistry = metricRegistry;
        this.logger = contextLogger;
        initMetricPeriodic(vertx);
    }

    /**
     * Initialize the remaining fields if initially used skeleton constructor
     *
     * @param maxSize                        Maximum size of each queue
     * @param partitionQueueResumePercentage Percentage of queue size at which to resume processing
     * @param consumerGroupName              Consumer group name
     * @param topicsToPoll                   Topics that consumer group is polling
     */
    protected void init(int maxSize, int partitionQueueResumePercentage, String consumerGroupName,
                        Set<String> topicsToPoll) {
        this.maxSize = maxSize;
        this.queueResumeThreshold = (int) Math.floor(maxSize * partitionQueueResumePercentage / 100.00);
        this.consumerGroupName = consumerGroupName;
        this.logger.debug("PartitionQueueManager initialized with maxSize of {} and partitionQueueResumePercentage"
                        + " of {}. Calculated queueResumeThreshold is {} records",
                maxSize, partitionQueueResumePercentage, queueResumeThreshold);
        initializePartitionGroupNameMap(topicsToPoll);
    }

    /**
     * Initialize topicPartitionGroupNameMap with topics to poll
     *
     * @param topicsToPoll  topics polled by the consumer
     */
    private void initializePartitionGroupNameMap(Set<String> topicsToPoll) {
        for (String kafkaTopic : topicsToPoll) {
            TreeMap<Integer, String> topicTreeMap = new TreeMap<>();
            String mpfTopic = TLMPFKafkaUtils.convertKafkaTopicToMPFTopicFQN(kafkaTopic);
            MPFConfigRetriever.getInstance().getConfigForMessageTopic(mpfTopic)
                    .map(ActionFetchMessageTopicMessageTopicTypeDef::getPartitionGroups)
                    .doOnSuccess(partitionGroups -> {
                        partitionGroups.forEach(pg -> pg.getRanges()
                                .forEach(range -> topicTreeMap.put(range.getEndIndex(), pg.getName())));
                        topicPartitionGroupNameMap.put(kafkaTopic, topicTreeMap);
                    }).subscribe();
        }
    }

    /**
     * Convert topicPartition to PartitionGroupName
     *
     * @param topicPartition topic partition info
     * @return partition group name based on topic partition info
     */
    protected String getPartitionGroupNameFromTopicPartition(TopicPartition topicPartition) {
        TreeMap<Integer, String> topicTree = topicPartitionGroupNameMap.get(topicPartition.getTopic());
        if (Objects.isNull(topicTree)) {
            return DEFAULT_PARTITION_GROUP;
        }

        Map.Entry<Integer, String> partitionNameEntry = topicTree.ceilingEntry(topicPartition.getPartition());
        return (partitionNameEntry != null) ? partitionNameEntry.getValue() : DEFAULT_PARTITION_GROUP;
    }

    /**
     * Create a 5-second periodic timer to fire that records the queue sizes
     * in a distribution summary
     *
     * @param vertx Vertex to create a periodic
     */
    private void initMetricPeriodic(Vertx vertx) {
        vertx.setPeriodic(1000, 5000, id -> {
            for (TopicPartition tp : partitionToQueue.keySet()) {
                metricRegistry.summary(this.getClass(), PC_PARTITION_QUEUE_SIZE, List.of(
                        Pair.of(CONSUMER_GROUP_NAME_TAG, consumerGroupName),
                        Pair.of(PARTITION_GROUP_NAME_TAG, getPartitionGroupNameFromTopicPartition(tp))
                )).record(partitionToQueue.get(tp).size());
            }
        });
    }

    /**
     * Add queues for the given topic partitions
     *
     * @param topicPartitions   Set of TopicPartition to add queues for
     */
    public void partitionsAssigned(Set<TopicPartition> topicPartitions) {
        for (TopicPartition topicPartition: topicPartitions) {
            partitionToQueue.computeIfAbsent(topicPartition, tp -> new ConcurrentLinkedDeque<>());
        }
    }

    /**
     * Seek to the latest committed offsets for the given partitions.
     *
     * @param partitions Partitions to seek for
     * @return Completable after attempting to seek to latest committed offset for given partitions.
     */
    public Completable seekToLatestOffsets(Set<TopicPartition> partitions) {
        if (CollectionUtils.isEmpty(partitions)) {
            return Completable.complete();
        }
        return mpfKafkaClient.getLatestOffsets(partitions)
                .doOnSuccess(offsetMap -> offsetMap.forEach(this::seekToLatestOffset))
                .ignoreElement()
                .onErrorComplete(err -> {
                    logger.warn("Failed to get latest offsets and seek for partitions {}", partitions);
                    return true;
                });
    }

    /**
     * Seek to the given offset for the partition by removing records with lower offsets from the queue.
     *
     * @param partition Partition queue to trim until reaching the given offset
     * @param offset    Offset to seek to
     */
    private void seekToLatestOffset(TopicPartition partition, Long offset) {
        partitionToLatestOffset.put(partition, offset);
        ConcurrentLinkedDeque<KafkaConsumerRecord<String, String>> queue = partitionToQueue.get(partition);
        if (Objects.isNull(queue)) {
            logger.warn("Attempted to seek for unassigned partition queue: {}", partition);
            return;
        }
        int removedRecords = 0;
        while (!queue.isEmpty() && queue.peek().offset() < offset) {
            queue.poll();
            removedRecords++;
        }

        logger.info("Seeked to latest committed offset {} for partition {}. Removed {} records from queue.",
                offset, partition, removedRecords);
    }

    /**
     * Remove queues for the revoked topic partitions.
     *
     * @param revokedPartitions Partitions to remove queues for
     */
    public void partitionsRevoked(Set<TopicPartition> revokedPartitions) {
        revokedPartitions.forEach(partition -> {
            partitionToQueue.remove(partition);
            partitionToLatestOffset.remove(partition);
        });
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
        long latestCommittedOffset = partitionToLatestOffset.getOrDefault(topicPartition, 0L);
        if (record.offset() < latestCommittedOffset) {
            logger.warn("Attempted to add record to partition queue {} for offset {}, but the latest "
                    + "committed offset is {}, skipping this record",
                    topicPartition, record.offset(), latestCommittedOffset);
            return Optional.empty();
        }
        queue.add(record);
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
            AtomicReference<Timer.Sample> sampleRef = partitionIdleRefMap.get(topicPartition);
            if (Objects.nonNull(sampleRef)) {
                var sample = sampleRef.getAndSet(null);
                if (Objects.nonNull(sample)) {
                    sample.stop(metricRegistry.timer(this.getClass(), PC_PARTITION_PAUSE_TIMER,
                            List.of(Pair.of(PARTITION_GROUP_NAME_TAG,
                                            getPartitionGroupNameFromTopicPartition(topicPartition)),
                                    Pair.of(CONSUMER_GROUP_NAME_TAG, consumerGroupName))));
                }
            }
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

    public String getConsumerGroupName() {
        return this.consumerGroupName;
    }
}
