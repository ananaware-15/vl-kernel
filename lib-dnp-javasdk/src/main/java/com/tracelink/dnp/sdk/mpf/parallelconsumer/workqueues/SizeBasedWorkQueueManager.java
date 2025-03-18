/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.PartitionQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.SizeBasedWorkClassification;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.common.header.Header;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentLinkedQueue;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.CONSUMER_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_WORKER_QUEUE_SIZE;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_WORK_CLASSIFICATION_TAG;

/**
 * Sized Based implementation of work queue manager that uses multiple classes of work.
 * <p>
 * Created by Bill Pham on 11Mar2025
 */
public class SizeBasedWorkQueueManager extends BaseWorkQueueManager {

    public static final String MPF_TOTAL_MESSAGE_SIZE_HEADER = "MPF_TOTAL_MESSAGE_SIZE";
    public static final Long BYTES_IN_KB = 1000L;
    private final Map<WorkClassification, ConcurrentLinkedQueue<TopicPartition>> workQueueMap = new HashMap<>();
    private final TreeMap<Long, WorkClassification> sizeToClassification = new TreeMap<>();
    private final Map<String, SizeBasedWorkClassification> workClassificationMap;
    private WorkClassification defaultWorkClassification;

    /**
     * Constructor
     *
     * @param partitionQueueManager     PartitionQueueManager
     * @param workClassifications       map of work classifications by their name
     * @param workQueuePollingDelayMs   Polling delay when queue is empty
     * @param metricRegistry            Default metric registry
     * @param waitCycleIntervalMs       Polling delay after record is memory throttled and being retried with wait cycle
     * @param vertx                     Vertx instance
     * @param logger                    Context logger
     */
    public SizeBasedWorkQueueManager(PartitionQueueManager partitionQueueManager,
                                     Map<String, SizeBasedWorkClassification> workClassifications,
                                     long workQueuePollingDelayMs, DefaultMetricRegistry metricRegistry,
                                     long waitCycleIntervalMs, Vertx vertx, ContextLogger logger) {
        super(partitionQueueManager, new HashSet<>(workClassifications.values()), workQueuePollingDelayMs,
                waitCycleIntervalMs, vertx, metricRegistry, logger);
        this.workClassificationMap = workClassifications;
        workClassifications.values().forEach(workClassification -> {
            workQueueMap.computeIfAbsent(workClassification, key -> new ConcurrentLinkedQueue<>());
            sizeToClassification.put(workClassification.getLowerBoundInKb() * BYTES_IN_KB, workClassification);
            if (workClassification.isDefaultProcessorClass()) {
                this.defaultWorkClassification = workClassification;
            }
        });
    }

    @Override
    protected void initWorkerQueueSizeMetric(DefaultMetricRegistry metricRegistry,
                                             Set<WorkClassification> workClassifications) {
        vertx.setPeriodic(5000, id -> workClassifications.forEach(workClassification ->
                metricRegistry.summary(this.getClass(), PC_WORKER_QUEUE_SIZE, List.of(
                                Pair.of(CONSUMER_GROUP_NAME_TAG, partitionQueueManager.getConsumerGroupName()),
                                Pair.of(PC_WORK_CLASSIFICATION_TAG, workClassification.toString())))
                        .record(workQueueMap.computeIfAbsent(workClassification, key -> new ConcurrentLinkedQueue<>())
                                .size())));
    }

    @Override
    public Optional<KafkaConsumerRecord<String, String>> takeRecord(WorkClassification workClassification) {
        if (isPaused.get()) {
            logger.debug("Work queue is currently paused. No record will be queued for processing");
            return Optional.empty();
        }
        Optional<KafkaConsumerRecord<String, String>> recordOptional = takeRecordForClass(workClassification);
        if (recordOptional.isPresent()) {
            return recordOptional;
        }

        // If no record is found, try the whitelisted classes
        List<String> whiteListedClasses = workClassification.getWhiteListedClasses();
        if (Objects.nonNull(whiteListedClasses)) {
            logger.debug(() -> String.format("No records present for %s, looking at white listed classes: %s",
                    workClassification, whiteListedClasses));
            for (String whiteListedClass : whiteListedClasses) {
                recordOptional = takeRecordForClass(workClassificationMap.get(whiteListedClass));
                if (recordOptional.isPresent()) {
                    return recordOptional;
                }
            }
        }
        return Optional.empty();
    }

    /**
     * Get a kafka record from the queue by work classification
     *
     * @param workClassification work classification
     * @return Kafka record if one exists
     */
    protected Optional<KafkaConsumerRecord<String, String>> takeRecordForClass(WorkClassification workClassification) {
        TopicPartition topicPartition = workQueueMap.get(workClassification).poll();
        if (Objects.isNull(topicPartition)) {
            return Optional.empty();
        }
        return partitionQueueManager.takeRecord(topicPartition);
    }

    @Override
    protected void queuePartitionForProcessing(KafkaConsumerRecord<String, String> record,
                                               TopicPartition topicPartition) {
        logger.debug(() -> "Queueing partition " + topicPartition + " for processing.");
        Header recordHeader = record.getDelegate().record().headers().lastHeader(MPF_TOTAL_MESSAGE_SIZE_HEADER);
        if (Objects.isNull(recordHeader) || Objects.isNull(recordHeader.value())) {
            logger.debug(() -> String.format("No message size present from Kafka record headers: %s",
                    record.getDelegate().headers()));
            workQueueMap.get(defaultWorkClassification).add(topicPartition);
        } else {
            long messageSize = Long.parseLong(new String(recordHeader.value()));
            WorkClassification workClass = classify(messageSize);
            logger.debug(() -> String.format("Message with message size: %s was classified to %s work classification",
                    messageSize, workClass));
            workQueueMap.get(workClass).add(topicPartition);
        }
    }

    /**
     * Determine the work classification based on the size
     *
     * @param messageSize size of the message to classify
     * @return work classification
     */
    private WorkClassification classify(long messageSize) {
        Map.Entry<Long, WorkClassification> entry = sizeToClassification.floorEntry(messageSize);
        if (Objects.isNull(entry)) {
            return defaultWorkClassification;
        }
        return entry.getValue();
    }

    @Override
    public void partitionsRevoked(Set<TopicPartition> revokedPartitions) {
        workQueueMap.values().forEach(queue -> queue.removeIf(revokedPartitions::contains));
        revokedPartitions.forEach((topicPartition) -> {
            if (partitionToWaitCycleTimerId.containsKey(topicPartition)) {
                long timerId = partitionToWaitCycleTimerId.remove(topicPartition);
                vertx.cancelTimer(timerId);
            }
            partitionsNotProcessing.remove(topicPartition);
        });
    }

    @Override
    public void clearQueues() {
        workQueueMap.values().forEach(ConcurrentLinkedQueue::clear);
        partitionToWaitCycleTimerId.forEach(((topicPartition, timerId) -> vertx.cancelTimer(timerId)));
        partitionToWaitCycleTimerId.clear();
    }
}
