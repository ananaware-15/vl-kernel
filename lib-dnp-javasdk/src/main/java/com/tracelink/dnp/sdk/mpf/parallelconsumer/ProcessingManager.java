/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.exceptions.MPFWaitCycleException;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.BaseWorkQueueManager;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.ConcurrentHashSet;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.S3_EXCEPTION_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient.isMessageFromSqs;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.CONSUMER_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_S3_THROTTLING_ERROR_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_PROCESSOR_IDLE_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_WORK_CLASSIFICATION_TAG;
import static java.lang.Boolean.TRUE;

/**
 * Class responsible for managing processors for parallel consumer.
 * <p>
 * Created by Alex Stucki on 17DEC2024
 */
public class ProcessingManager {

    private final BaseWorkQueueManager kafkaWorkQueueManager;
    private final BaseWorkQueueManager sqsWorkQueueManager;
    private final OffsetManager offsetManager;
    private final MPFController controller;
    private final Function<List<KafkaConsumerRecord<String, String>>, Completable> backoffFunction;
    private final ContextLogger logger;
    private final AtomicBoolean isShuttingDown = new AtomicBoolean(false);
    private final Set<TopicPartition> activePartitions = new ConcurrentHashSet<>();
    private final Map<TopicPartition, Integer> revokedPartitionRefreshCountMap = new ConcurrentHashMap<>();
    private final Map<WorkClassification, List<Flowable<Object>>> processors =
            new ConcurrentHashMap<>();
    private final long processorPollingDelayMs;
    private final long partitionLockTimeoutMs;
    private final int partitionLockMaxRefreshCount;
    private Disposable partitionLockRefreshDisposable;
    private final AtomicBoolean isStarted = new AtomicBoolean(false);
    private final Counter s3ThrottlingExceptionCounter;
    private final AtomicReference<Timer.Sample> processorIdleRef = new AtomicReference<>();
    private final String consumerGroupName;
    private final DefaultMetricRegistry metricRegistry;
    // Allow buffer for 1+3 retries of acquiring the lock to timeout after 10 seconds, plus backoff between retries.
    static final long LOCK_EXPIRY_BUFFER_MS = 45000L;

    /**
     * Constructor.
     *
     * @param controller             MPF Controller
     * @param kafkaWorkQueueManager  Work Queue Manager for Kafka Messages
     * @param sqsWorkQueueManager    Work Queue Manager for SQS Messages
     * @param offsetManager          Offset Manager
     * @param parallelConsumerConfig Parallel Consumer Config
     * @param backoffFunction        Function to invoke SQS backoff
     * @param logger                 Context Logger
     * @param metricRegistry         Default Metric Registry
     * @param consumerGroupName      Consumer Group Name
     */
    public ProcessingManager(MPFController controller, BaseWorkQueueManager kafkaWorkQueueManager,
                             BaseWorkQueueManager sqsWorkQueueManager, OffsetManager offsetManager,
                             ParallelConsumer parallelConsumerConfig, ContextLogger logger,
                             Function<List<KafkaConsumerRecord<String, String>>, Completable> backoffFunction,
                             DefaultMetricRegistry metricRegistry, String consumerGroupName) {
        this.controller = controller;
        this.kafkaWorkQueueManager = kafkaWorkQueueManager;
        this.sqsWorkQueueManager = sqsWorkQueueManager;
        this.offsetManager = offsetManager;
        this.processorPollingDelayMs = parallelConsumerConfig.getProcessorPollingDelayMs();
        this.partitionLockTimeoutMs = parallelConsumerConfig.getRedisPartitionLockTimeoutMs();
        this.partitionLockMaxRefreshCount = calculateMaxPartitionLockRefreshCount(
                parallelConsumerConfig.getMaxMessageProcessingTimeInMins(), partitionLockTimeoutMs);
        this.backoffFunction = backoffFunction;
        this.logger = logger;
        this.s3ThrottlingExceptionCounter = metricRegistry.counter(this.getClass(),
                MESSAGE_S3_THROTTLING_ERROR_COUNTER);
        this.metricRegistry = metricRegistry;
        this.consumerGroupName = consumerGroupName;
    }

    /**
     * Calculate the max times that a partition lock can be refreshed after which it should be allowed to expire
     *
     * @param maxMessageProcessingTimeInMins Processing timeout in minutes
     * @param partitionLockTimeoutMs         Partition lock refresh time in milliseconds
     * @return Number of times a lock for a revoked partition can be refreshed.
     */
    private int calculateMaxPartitionLockRefreshCount(int maxMessageProcessingTimeInMins, long partitionLockTimeoutMs) {
        long processingTimeoutMs = TimeUnit.MINUTES.toMillis(maxMessageProcessingTimeInMins);
        return (int) Math.ceil((1.0 * processingTimeoutMs) / partitionLockTimeoutMs) - 1;
    }

    /**
     * Create processors for the given work classification and start processing records as the become available.
     *
     * @param processorClasses  Processor classes to create processors for
     */
    public synchronized void startProcessing(Set<? extends WorkClassification> processorClasses) {
        if (isStarted.compareAndSet(false, true)) {
            processorClasses.forEach(this::createProcessors);
        }
    }

    /**
     * Create a set of processors for a work classification and start processing records as the become available.
     *
     * @param workClassification Work classification to create processors for
     */
    private void createProcessors(WorkClassification workClassification) {
        logger.info("Creating {} processors for work classification {}",
                workClassification.getNumberOfProcessors(), workClassification.getWorkClassification());

        List<Flowable<Object>> processorFlowables = new ArrayList<>();

        for (int i = 0; i < workClassification.getNumberOfProcessors(); i++) {
            Flowable<Object> processor = Flowable.defer(() ->
                    Flowable.fromCallable(() -> sqsWorkQueueManager.takeRecord(workClassification)
                            .or(() -> kafkaWorkQueueManager.takeRecord(workClassification)))
                            .flatMap(recordOptional -> {
                                if (recordOptional.isPresent()) {
                                    recordProcessorIdleTimer(workClassification);
                                    return processRecord(recordOptional.get())
                                            .toFlowable()
                                            .onErrorResumeNext(error -> {
                                                logger.error("Error in processor for work classification "
                                                        + workClassification.getWorkClassification(), error);
                                                return Flowable.empty();
                                            });
                                } else {
                                    processorIdleRef.compareAndSet(null, Timer.start());
                                    return Flowable.timer(processorPollingDelayMs, TimeUnit.MILLISECONDS)
                                            .flatMap(x -> Flowable.empty());
                                }
                            })
                            .repeatWhen(completed -> completed.delay(1, TimeUnit.MILLISECONDS))
                            .doOnComplete(() -> logger.info(
                                    String.format("Processor for [%s] completed",
                                            workClassification.getWorkClassification())))
                            .doOnCancel(() -> logger.info(
                                    String.format("Processor for [%s] was cancelled",
                                            workClassification.getWorkClassification())))
                            .doOnError(error -> logger.error(
                                    String.format("Processor for [%s] failed with error",
                                            workClassification.getWorkClassification()), error))
                            .doFinally(() -> logger.info(
                                    String.format("Processor for [%s] terminated",
                                            workClassification.getWorkClassification())))
            );

            processorFlowables.add(processor);
            processor.subscribeOn(Schedulers.io()).subscribe();
        }

        processors.put(workClassification, processorFlowables);
    }

    /**
     * Stop the processor idle timer and record the time
     *
     * @param workClassification    work classification for metric tag
     */
    private void recordProcessorIdleTimer(WorkClassification workClassification) {
        var sample = processorIdleRef.getAndSet(null);
        if (Objects.nonNull(sample)) {
            sample.stop(metricRegistry.timer(this.getClass(), PC_PROCESSOR_IDLE_TIMER,
                    List.of(Pair.of(CONSUMER_GROUP_NAME_TAG, consumerGroupName),
                            Pair.of(PC_WORK_CLASSIFICATION_TAG,
                                    workClassification.toString()))));
        }
    }

    /**
     * Process a record after pulling it from the work queue.
     *
     * @param record    Record to process
     * @return Completable
     */
    private Completable processRecord(KafkaConsumerRecord<String, String> record) {
        TopicPartition topicPartition = new TopicPartition(record.topic(), record.partition());
        if (!isMessageFromSqs(record)) {
            // Only track active kafka partitions
            activePartitions.add(topicPartition);
            logger.debug(() -> "Processing record from topicPartition " + topicPartition + ". Currently there are "
                    + activePartitions.size() + " active partitions");
        }
        return controller.processConsumerRecord(record, "pc_no_consumer_id", "pc_no_batch_id")
                .onErrorResumeNext(err -> handleProcessingError(err, record, topicPartition))
                .doOnEvent(err -> handleCompletedProcessing(record, topicPartition, err))
                .onErrorComplete()
                .subscribeOn(Schedulers.io());
    }

    /**
     * Handle the successful or error result from processing a record. In either case, update the offset and clear the
     * record from the work queue and remove partition from active partitions.
     *
     * @param record            Record that was processed
     * @param topicPartition    Partition record was consumed from
     * @param err               Error encountered during processing
     */
    private void handleCompletedProcessing(KafkaConsumerRecord<String, String> record, TopicPartition topicPartition,
                                           Throwable err) {
        if (Objects.nonNull(err)) {
            if (err instanceof MPFWaitCycleException) {
                getWorkQueueManager(record).onThrottledProcessing(record);
                return;
            }
            logger.error("Error encountered processing record with offset of {} from partition {}. To "
                    + "avoid blocking further processing from this partition, this message will be skipped",
                    record.offset(), topicPartition, err);
        } else {
            logger.debug(() -> "Completed processing record from topicPartition " + topicPartition);
        }
        offsetManager.onCompletedProcessing(record);
        getWorkQueueManager(record).onCompletedProcessing(record);
        if (!isMessageFromSqs(record)) {
            activePartitions.remove(topicPartition);
            revokedPartitionRefreshCountMap.remove(topicPartition);
        }
    }

    /**
     * Catch any errors that occur as part of message processing and send them to the backoff function.
     *
     * @param err               Encountered error
     * @param record            Record that encountered the error
     * @param topicPartition    Partition record was consumed from
     * @return Completable
     */
    private Completable handleProcessingError(Throwable err, KafkaConsumerRecord<String, String> record,
                                              TopicPartition topicPartition) {
        if (err instanceof MPFWaitCycleException) {
            return Completable.error(err);
        }
        logger.error("Processor encountered an error while processing a record from partition "
                + topicPartition, err);
        if (MPFErrorHandlingUtil.isS3ThrottlingException(err)) {
            s3ThrottlingExceptionCounter.increment();
        }
        record.getDelegate().record().headers().add(S3_EXCEPTION_ENCOUNTERED_HEADER,
                TRUE.toString().getBytes(StandardCharsets.UTF_8));
        return backoffFunction.apply(List.of(record));
    }

    /**
     * Get the relevant work queue manager based on whether the given record was received from Kafka or SQS.
     *
     * @param record Kafka consumer record
     * @return Work queue manager corresponding to whether the record was received from Kafka or SQS.
     */
    private BaseWorkQueueManager getWorkQueueManager(KafkaConsumerRecord<String, String> record) {
        return isMessageFromSqs(record) ? sqsWorkQueueManager : kafkaWorkQueueManager;
    }

    /**
     * Shuts down the processing manager and all its associated processors.
     */
    public void shutdown() {
        isShuttingDown.set(true);
        processors.values().forEach(processorList -> processorList
                .forEach(processor -> processor.unsubscribeOn(Schedulers.io())));
        processors.clear();
    }

    /**
     * Handle partitions revoked.
     *
     * @param revokedPartitions Set of revoked partitions
     */
    public void partitionsRevoked(Set<TopicPartition> revokedPartitions) {
        if (TLMessagePipelineManager.isPodShuttingDown()
                || !MPFConfigRetriever.getInstance().useRedisOffsetManagement()) {
            return;
        }
        Observable.fromIterable(revokedPartitions)
                .filter(activePartitions::contains)
                .flatMapSingle(this::acquirePartitionLock)
                .ignoreElements()
                .doOnComplete(this::startTimerToRefreshPartitionLocks)
                .subscribeOn(Schedulers.io())
                .subscribe();
    }

    /**
     * Acquire lock for the given partition.
     *
     * @param partition Partition to acquire lock for
     * @return True if able to acquire lock, false if unable after exhausting retries.
     */
    private Single<Boolean> acquirePartitionLock(TopicPartition partition) {
        return MPFRedisClient.getInstance().acquireRevokedPartitionLock(partition,
                        consumerGroupName, partitionLockTimeoutMs + LOCK_EXPIRY_BUFFER_MS, logger)
                .doOnSuccess(lockAcquired -> {
                    if (lockAcquired) {
                        int updatedRefreshCount = revokedPartitionRefreshCountMap.getOrDefault(partition, -1) + 1;
                        if (updatedRefreshCount == 0) {
                            logger.info("Acquired lock for revoked partition " + partition);
                        } else {
                            logger.debug(() -> "Acquired lock for revoked partition " + partition + ". The lock has "
                                    + "been refreshed " + updatedRefreshCount + " times.");
                        }
                        if (updatedRefreshCount < partitionLockMaxRefreshCount) {
                            revokedPartitionRefreshCountMap.put(partition, updatedRefreshCount);
                        } else {
                            logger.debug(() -> "Lock for partition " + partition + " has already refreshed "
                                    + updatedRefreshCount + " times. Will not refresh lock for this partition again.");
                            revokedPartitionRefreshCountMap.remove(partition);
                        }
                    } else {
                        logger.warn(() -> "Unable to acquire lock for revoked partition " + partition);
                        revokedPartitionRefreshCountMap.remove(partition);
                    }
                });
    }

    /**
     * Start observable timer to refresh partition locks for in-progress messages if one is not already running.
     */
    private void startTimerToRefreshPartitionLocks() {
        if (Objects.isNull(partitionLockRefreshDisposable) || partitionLockRefreshDisposable.isDisposed()) {
            partitionLockRefreshDisposable = Observable.interval(partitionLockTimeoutMs, TimeUnit.MILLISECONDS,
                            Schedulers.io())
                    .takeWhile(ign -> !TLMessagePipelineManager.isPodShuttingDown()
                            && !revokedPartitionRefreshCountMap.isEmpty()
                            && MPFConfigRetriever.getInstance().useRedisOffsetManagement())
                    .doOnEach(ign -> logger.debug(() -> "Refreshing locks for revoked partitions. Currently there are "
                            + revokedPartitionRefreshCountMap.size() + " revoked partitions still processing."))
                    .flatMapCompletable(ign -> Observable.fromIterable(revokedPartitionRefreshCountMap.keySet())
                            .flatMapCompletable(partition -> acquirePartitionLock(partition).ignoreElement()))
                    .subscribeOn(Schedulers.io())
                    .doOnComplete(() -> logger.debug(() -> "Completed refreshing locks for revoked partitions."))
                    .doOnDispose(() -> logger.debug(() -> "Stopped refreshing locks for revoked partitions."))
                    .subscribe();
        }
    }
}
