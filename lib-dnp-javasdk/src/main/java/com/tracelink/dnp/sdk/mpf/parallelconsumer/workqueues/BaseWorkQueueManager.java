/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MessageHolder;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.PartitionQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.SqsPartitionQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.ConcurrentHashSet;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_SQS_WORKER_QUEUE_SIZE;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_WORKER_QUEUE_SIZE;

/**
 * Base class for work queue managers.
 * <p>
 * Created by Alex Stucki on 16DEC2024
 */
public abstract class BaseWorkQueueManager {
    protected final PartitionQueueManager partitionQueueManager;
    protected final Map<TopicPartition, Long> lockedPartitionToAssignmentTimeMap = new ConcurrentHashMap<>();
    protected final Set<TopicPartition> partitionsNotProcessing = new ConcurrentHashSet<>();
    protected final Set<TopicPartition> partitionsCurrentlyProcessingMessage = new ConcurrentHashSet<>();
    protected final Map<TopicPartition, Long> partitionToWaitCycleTimerId = new ConcurrentHashMap<>();
    protected final ContextLogger logger;
    protected final Set<WorkClassification> workClassifications;
    private final long workQueuePollingDelayMs;
    private final long waitCycleIntervalMs;
    private final long redisLockPollingIntervalMs;
    private final long redisLockTimeoutMs;
    private final long maxMessageProcessingTimeInMs;
    private final String consumerGroupName;
    private final boolean isSqsWorkerQueue;
    private final Disposable workQueueStateLoggingDisposable;
    private Disposable lockedPartitionsDisposable;
    private Disposable partitionsNotProcessingDisposable;
    protected final AtomicBoolean isPaused = new AtomicBoolean(false);
    protected final Vertx vertx;
    public static final int DEFAULT_WAIT_CYCLE_INTERVAL_MS = 2000;
    private static final long WORK_QUEUE_STATE_LOG_PERIOD_MS = TimeUnit.MINUTES.toMillis(1);

    protected BaseWorkQueueManager(PartitionQueueManager partitionQueueManager,
                                   Set<WorkClassification> workClassifications,
                                   ParallelConsumer parallelConsumerConfig,
                                   Vertx vertx,
                                   DefaultMetricRegistry metricRegistry,
                                   ContextLogger logger) {
        this.partitionQueueManager = partitionQueueManager;
        this.workClassifications = workClassifications;
        this.workQueuePollingDelayMs = parallelConsumerConfig.getWorkQueuePollingDelayMs();
        this.waitCycleIntervalMs = Optional.ofNullable(parallelConsumerConfig.getWaitCycleInterval())
                .orElse(DEFAULT_WAIT_CYCLE_INTERVAL_MS);
        this.redisLockPollingIntervalMs = parallelConsumerConfig.getRedisPartitionLockPollingIntervalMs();
        this.redisLockTimeoutMs = parallelConsumerConfig.getRedisPartitionLockTimeoutMs();
        this.maxMessageProcessingTimeInMs =
                TimeUnit.MINUTES.toMillis(parallelConsumerConfig.getMaxMessageProcessingTimeInMins());
        this.consumerGroupName = partitionQueueManager.getConsumerGroupName();
        this.isSqsWorkerQueue = partitionQueueManager instanceof SqsPartitionQueueManager;
        this.vertx = vertx;
        this.logger = logger;
        initWorkerQueueSizeMetric(metricRegistry, workClassifications);
        this.workQueueStateLoggingDisposable = initWorkQueueStateLogging();
    }

    /**
     * Create distribution summary metrics based on worker queue size with consumer group name
     * and work classification tags
     *
     * @param metricRegistry        Metric Registry
     * @param workClassifications   set of work classification
     */
    abstract void initWorkerQueueSizeMetric(DefaultMetricRegistry metricRegistry,
                                            Set<WorkClassification> workClassifications);

    /**
     * Get the implementation-specific portion of the work queue state log.
     *
     * @return Implementation-specific work queue state string prefixed with a comma.
     */
    protected abstract String getImplementationSpecificStateSnapshot();

    /**
     * Get the name of the metric based on whether the work queues are for kafka or SQS messages.
     *
     * @return Worker queue size metric name.
     */
    protected String getWorkerQueueSizeMetricName() {
        return isSqsWorkerQueue ? PC_SQS_WORKER_QUEUE_SIZE : PC_WORKER_QUEUE_SIZE;
    }

    /**
     * Create a periodic debug log which snapshots the current work queue manager state.
     *
     * @return Disposable for the interval started for logging work queue manager state.
     */
    private Disposable initWorkQueueStateLogging() {
        return Observable.interval(WORK_QUEUE_STATE_LOG_PERIOD_MS, TimeUnit.MILLISECONDS, Schedulers.io())
                .subscribe(ign -> logger.debug(() ->
                        (isSqsWorkerQueue ? "SQS" : "Kafka") + " work queue state: "
                        + "partitionsCurrentlyProcessingMessage="
                        + snapshotTopicPartitions(partitionsCurrentlyProcessingMessage)
                        + ", partitionsNotProcessing=" + snapshotTopicPartitions(partitionsNotProcessing)
                        + ", lockedPartitions=" + snapshotTopicPartitions(lockedPartitionToAssignmentTimeMap.keySet())
                        + getImplementationSpecificStateSnapshot()));
    }

    /**
     * Take the next record from the work queue for the given work classification if one is available.
     *
     * @param workClassification Work classification for which to take the record
     * @return Optional Message holder of Kafka record
     */
    public abstract Optional<MessageHolder> takeRecord(WorkClassification workClassification);

    /**
     * Clear work queues of revoked partitions
     *
     * @param revokedPartitions Set of revoked partitions
     */
    public void partitionsRevoked(Set<TopicPartition> revokedPartitions) {
        revokedPartitions.forEach((topicPartition) -> {
            if (partitionToWaitCycleTimerId.containsKey(topicPartition)) {
                long timerId = partitionToWaitCycleTimerId.remove(topicPartition);
                vertx.cancelTimer(timerId);
            }
            lockedPartitionToAssignmentTimeMap.remove(topicPartition);
            partitionsNotProcessing.remove(topicPartition);
        });
    }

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
        logger.info(() -> "Pausing work queues");
        isPaused.set(true);
    }

    /**
     * Resume giving work to the processing manager.
     */
    public void resumeWorkQueues() {
        logger.info(() -> "Resuming work queues");
        isPaused.set(false);
    }

    /**
     * Clear work queues.
     */
    public void clearQueues() {
        partitionToWaitCycleTimerId.forEach(((topicPartition, timerId) -> vertx.cancelTimer(timerId)));
        partitionToWaitCycleTimerId.clear();
        workQueueStateLoggingDisposable.dispose();
        lockedPartitionToAssignmentTimeMap.clear();
        partitionsNotProcessing.clear();
    }

    /**
     * Assign partitions for the WorkQueueManager to poll. Each partition must first be checked for a lock before
     * being queued for processing Kafka messages. Sqs partitions do not need to acquire lock.
     *
     * @param topicPartitions Set of TopicPartitions to poll
     */
    public void assignPartitions(Set<TopicPartition> topicPartitions) {
        if (MPFConfigRetriever.getInstance().useRedisOffsetManagement()
                && !(partitionQueueManager instanceof SqsPartitionQueueManager)) {
            long timeNow = MessageUtils.getTimeNow();
            topicPartitions.forEach(partition -> lockedPartitionToAssignmentTimeMap.put(partition, timeNow));
            if (isLockedPartitionPollingPaused()) {
                pollLockedPartitions();
            }
        } else {
            partitionsNotProcessing.addAll(topicPartitions);
            if (isPartitionPollingPaused()) {
                pollPartitionsNotProcessing();
            }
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
        partitionsCurrentlyProcessingMessage.remove(topicPartition);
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
     * @param record Message holder of record that was memory throttled.
     */
    public void onThrottledProcessing(MessageHolder record) {
        Optional<TopicPartition> partitionOptional = partitionQueueManager.reprocessRecord(record);
        if (partitionOptional.isPresent()) {
            logger.info("Topic {} partition {} encountered wait cycle for offset {}. Will re-poll the record after "
                    + "{} ms", record.topic(), record.partition(), record.offset(), waitCycleIntervalMs);
            TopicPartition partition = partitionOptional.get();
            partitionToWaitCycleTimerId.put(partition,
                    vertx.setTimer(waitCycleIntervalMs, ign -> {
                        partitionToWaitCycleTimerId.remove(partition);
                        onCompletedProcessing(record.getConsumerRecord());
                    }));
        } else {
            logger.info("Topic {} partition {} encountered wait cycle for offset {}. Partition is no longer assigned "
                    + "and so record will be re-processed by another consumer",
                    record.topic(), record.partition(), record.offset());
        }
    }

    /**
     * Report that processing failed for a record. Queue the record back at the front of its partition queue.
     *
     * @param record Message holder of record that failed to process or be sent to SQS
     */
    public void onProcessingError(MessageHolder record) {
        Optional<TopicPartition> partitionOptional = partitionQueueManager.reprocessRecord(record);
        if (partitionOptional.isPresent()) {
            onCompletedProcessing(record.getConsumerRecord());
        } else {
            logger.info("Topic {} partition {} encountered error during processing for offset {}. "
                            + "Partition is no longer assigned and so record will be re-processed by another consumer",
                    record.topic(), record.partition(), record.offset());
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
     * Poll partitions that need to acquire the partition lock.
     */
    private void pollLockedPartitions() {
        lockedPartitionsDisposable =
                Observable.interval(redisLockPollingIntervalMs, TimeUnit.MILLISECONDS, Schedulers.io())
                        .doOnEach(interval ->
                                logger.debug(() -> "Polling to acquire locks for partitions. Currently there are "
                                        + lockedPartitionToAssignmentTimeMap.size() + " partitions still locked "))
                        .flatMapCompletable(tick -> acquirePartitionLocksAndSeek())
                        .subscribeOn(Schedulers.io())
                        .doOnComplete(() -> logger.debug(() -> "Polling of locked partitions completed"))
                        .doOnError(error -> {
                            long delayMs = redisLockPollingIntervalMs * 5;
                            logger.error("Error polling locked partitions. "
                                    + "Polling will be attempted after a delay of " + delayMs + " ms", error);
                            vertx.setTimer(delayMs, timerId -> pollLockedPartitions());
                        }).subscribe();
    }

    /**
     * Acquire partition locks and seek to the latest committed offset for partitions whose locks are acquired.
     *
     * @return Completable after seeking for any partitions that were able to acquire locks for.
     */
    private Completable acquirePartitionLocksAndSeek() {
        if (!MPFConfigRetriever.getInstance().useRedisOffsetManagement()) {
            return Completable.fromAction(() -> {
                partitionsNotProcessing.addAll(lockedPartitionToAssignmentTimeMap.keySet());
                lockedPartitionToAssignmentTimeMap.clear();
                if (isPartitionPollingPaused()) {
                    pollPartitionsNotProcessing();
                }
            });
        }
        return Observable.fromIterable(lockedPartitionToAssignmentTimeMap.keySet())
                .flatMapSingle(partition -> acquirePartitionLock(partition)
                        .map(lockAcquired -> Pair.of(partition, lockAcquired)))
                .filter(Pair::getRight)
                .map(Pair::getLeft)
                .toList()
                .flatMapCompletable(acquiredPartitions -> {
                    if (CollectionUtils.isEmpty(acquiredPartitions)) {
                        return Completable.complete();
                    }
                    return partitionQueueManager.seekToLatestOffsets(Set.copyOf(acquiredPartitions))
                            .doOnComplete(() -> {
                                acquiredPartitions.forEach(partition -> {
                                    lockedPartitionToAssignmentTimeMap.remove(partition);
                                    partitionsNotProcessing.add(partition);
                                });
                                if (!acquiredPartitions.isEmpty() && isPartitionPollingPaused()) {
                                    pollPartitionsNotProcessing();
                                }
                            }).andThen(Completable.defer(() -> releasePartitionLocks(acquiredPartitions)));
                });
    }

    /**
     * Acquire lock for the given partition.
     *
     * @param partition Partition to acquire lock for
     * @return True if able to acquire lock or exceeded processing timeout, false if unable after exhausting retries.
     */
    private Single<Boolean> acquirePartitionLock(TopicPartition partition) {
        return MPFRedisClient.getInstance()
                .acquireAssignedPartitionLock(partition, consumerGroupName, redisLockTimeoutMs)
                .onErrorReturn(err -> {
                    logger.error("Error acquiring lock for assigned partition " + partition, err);
                    return false;
                }).map(lockAcquired -> {
                    boolean shouldSeek = lockAcquired;
                    long timeNow = MessageUtils.getTimeNow();
                    long timeToAcquireLockMs =
                            timeNow - lockedPartitionToAssignmentTimeMap.getOrDefault(partition, timeNow);
                    if (lockAcquired) {
                        logger.debug(() -> "Acquired lock for assigned partition " + partition + " after "
                                + timeToAcquireLockMs + " ms");
                    } else if (timeToAcquireLockMs > maxMessageProcessingTimeInMs) {
                        logger.warn(() -> "Unable to acquire lock for assigned partition " + partition + " within "
                                + maxMessageProcessingTimeInMs + " ms, will allow processing to start for partition.");
                        shouldSeek = true;
                    } else {
                        logger.debug(() -> "Unable to acquire lock for assigned partition " + partition + " after "
                                + timeToAcquireLockMs + " ms");
                    }
                    return shouldSeek;
                });
    }

    /**
     * Release lock for the given partitions.
     *
     * @param partitions Partitions to release lock for
     * @return Completable once locks are released
     */
    private Completable releasePartitionLocks(List<TopicPartition> partitions) {
        return Observable.fromIterable(partitions)
                .flatMapCompletable(partition ->
                        MPFRedisClient.getInstance().releaseAssignedPartitionLock(partition, consumerGroupName)
                                .doOnComplete(() ->
                                        logger.debug(() -> "Released lock for assigned partition " + partition))
                                .doOnError(err -> logger.warn("Error releasing lock for assigned partition "
                                        + partition, err)),
                        true)
                .onErrorComplete();
    }

    /**
     * Check if the lockedPartitions Disposable is active.
     *
     * @return True if locked partition polling is paused, else false
     */
    private boolean isLockedPartitionPollingPaused() {
        return Objects.isNull(lockedPartitionsDisposable) || lockedPartitionsDisposable.isDisposed();
    }

    /**
     * Poll partitions that do not contain work.
     */
    private void pollPartitionsNotProcessing() {
        partitionsNotProcessingDisposable = Observable.interval(workQueuePollingDelayMs,
                        TimeUnit.MILLISECONDS, Schedulers.io())
                .doOnEach(interval -> logger.debug(() -> "Polling paused partitions for work. Currently there are "
                        + partitionsNotProcessing.size() + " partitions not processing"))
                .flatMap(tick -> Observable.fromIterable(partitionsNotProcessing))
                .map(this::peekPartition)
                .filter(Optional::isPresent)
                .doOnEach(recordOptional -> {
                    if (Objects.nonNull(recordOptional) && Objects.nonNull(recordOptional.getValue())
                            && recordOptional.getValue().isPresent()) {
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
     * Snapshot a collection of topic partitions into a deterministic string representation.
     *
     * @param topicPartitions Topic partitions to snapshot
     * @return Sorted string representation of the topic partitions
     */
    protected String snapshotTopicPartitions(Iterable<TopicPartition> topicPartitions) {
        TreeMap<String, List<Integer>> partitionsByTopic = new TreeMap<>();
        for (TopicPartition topicPartition : topicPartitions) {
            partitionsByTopic
                    .computeIfAbsent(topicPartition.getTopic(), key -> new java.util.ArrayList<>())
                    .add(topicPartition.getPartition());
        }
        return partitionsByTopic.entrySet().stream()
                .map(entry -> entry.getKey() + "=" + entry.getValue().stream()
                        .sorted()
                        .map(String::valueOf)
                        .collect(Collectors.joining(", ", "[", "]")))
                .collect(Collectors.joining(", ", "[", "]"));
    }

    /**
     * Snapshot work queues by work classification into a deterministic string representation.
     *
     * @param queueMap Work queue map to snapshot
     * @return Sorted string representation of the work queue map
     */
    protected String snapshotWorkQueueMap(Map<WorkClassification, ? extends Iterable<TopicPartition>> queueMap) {
        TreeMap<String, String> snapshot = new TreeMap<>();
        queueMap.forEach((workClassification, topicPartitions) ->
                snapshot.put(workClassification.toString(), snapshotTopicPartitions(topicPartitions)));
        return snapshot.entrySet().stream()
                .map(entry -> entry.getKey() + "=" + entry.getValue())
                .collect(Collectors.joining(", ", "{", "}"));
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
