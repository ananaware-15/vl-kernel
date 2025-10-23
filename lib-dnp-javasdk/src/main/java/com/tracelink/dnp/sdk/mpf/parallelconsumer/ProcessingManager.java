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
import com.tracelink.dnp.sdk.mpf.parallelconsumer.offsetmanagement.OffsetManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.BaseWorkQueueManager;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Observable;
import io.reactivex.disposables.CompositeDisposable;
import io.reactivex.disposables.Disposable;
import io.reactivex.rxjava3.subjects.BehaviorSubject;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.ConcurrentHashSet;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.services.sqs.model.SqsException;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.S3_EXCEPTION_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient.isMessageFromSqs;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.CONSUMER_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_S3_THROTTLING_ERROR_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_PROCESSOR_IDLE_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PC_WORK_CLASSIFICATION_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.SQS_SEND_MESSAGE_ERROR_RETRY_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.SQS_SEND_MESSAGE_ERROR_SKIP_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.SQS_SEND_MESSAGE_RETRY_COUNT_TAG;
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
    private final int maxMessageProcessingTimeInMins;
    private final int partitionLockMaxRefreshCount;
    private Disposable partitionLockRefreshDisposable;
    private final AtomicBoolean isStarted = new AtomicBoolean(false);
    private final Counter s3ThrottlingExceptionCounter;
    private final AtomicReference<Timer.Sample> processorIdleRef = new AtomicReference<>();
    private final String consumerGroupName;
    private final DefaultMetricRegistry metricRegistry;
    private final CompositeDisposable processorsCompositeDisposable;
    private CountDownLatch processorCountdownLatch;
    // Allow buffer for 1+3 retries of acquiring the lock to timeout after 10 seconds, plus backoff between retries.
    static final long LOCK_EXPIRY_BUFFER_MS = 45000L;
    BehaviorSubject<Boolean> stopSignal = BehaviorSubject.createDefault(false);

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
        this.maxMessageProcessingTimeInMins = parallelConsumerConfig.getMaxMessageProcessingTimeInMins();
        this.partitionLockMaxRefreshCount = calculateMaxPartitionLockRefreshCount(
                this.maxMessageProcessingTimeInMins, partitionLockTimeoutMs);
        this.backoffFunction = backoffFunction;
        this.logger = logger;
        this.s3ThrottlingExceptionCounter = metricRegistry.counter(this.getClass(),
                MESSAGE_S3_THROTTLING_ERROR_COUNTER);
        this.metricRegistry = metricRegistry;
        this.consumerGroupName = consumerGroupName;
        this.processorsCompositeDisposable = new CompositeDisposable();
        initializeMetrics();
    }

    /**
     * Initialize metric for number of skips at 0.
     * Enables alerting on any instance of a message being skipped.
     */
    private void initializeMetrics() {
        metricRegistry.counter(ProcessingManager.class, SQS_SEND_MESSAGE_ERROR_SKIP_COUNTER).increment(0);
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
            int numProcessorsTotal = processorClasses.stream()
                    .mapToInt(WorkClassification::getNumberOfProcessors)
                    .sum();
            this.processorCountdownLatch = new CountDownLatch(numProcessorsTotal);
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
                            .repeatWhen(completed -> completed
                                    .flatMap(__ -> {
                                        if (isShuttingDown.get()) {
                                            processorCountdownLatch.countDown();
                                            return Flowable.empty();
                                        } else {
                                            return Flowable.just(1L)
                                                    .delay(1, TimeUnit.MILLISECONDS);
                                        }
                                    }))
                            .doOnComplete(() -> logger.info(String.format("Processor for [%s] completed",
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
            Disposable disposable = processor
                    .subscribeOn(Schedulers.io())
                    .unsubscribeOn(Schedulers.io())
                    .subscribe();
            processorsCompositeDisposable.add(disposable);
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
     * @param messageHolder Message holder of record to process
     * @return Completable
     */
    private Completable processRecord(MessageHolder messageHolder) {
        TopicPartition topicPartition = messageHolder.getTopicPartition();
        if (!isMessageFromSqs(messageHolder.getConsumerRecord())) {
            // Only track active kafka partitions
            activePartitions.add(topicPartition);
            logger.debug(() -> "Processing record from topicPartition " + topicPartition + ". Currently there are "
                    + activePartitions.size() + " active partitions");
        }
        return controller.processConsumerRecord(messageHolder, "pc_no_consumer_id", "pc_no_batch_id")
                .onErrorResumeNext(err -> handleProcessingError(err, messageHolder))
                .doOnEvent(err -> handleCompletedProcessing(messageHolder, err))
                .onErrorComplete()
                .subscribeOn(Schedulers.io());
    }

    /**
     * Handle the successful or error result from processing a record. In either case, update the offset and clear the
     * record from the work queue and remove partition from active partitions.
     *
     * @param messageHolder     The message holder
     * @param err               Error encountered during processing
     */
    private void handleCompletedProcessing(MessageHolder messageHolder,
                                           Throwable err) {
        KafkaConsumerRecord<String, String> record = messageHolder.getConsumerRecord();
        TopicPartition topicPartition = messageHolder.getTopicPartition();
        if (Objects.nonNull(err)) {
            if (err instanceof MPFWaitCycleException) {
                getWorkQueueManager(record).onThrottledProcessing(messageHolder);
            } else {
                handleSqsPublishError(err, messageHolder);
            }
        } else {
            logger.debug(() -> "Completed processing record from topicPartition " + topicPartition);
            offsetManager.onCompletedProcessing(messageHolder);
            getWorkQueueManager(record).onCompletedProcessing(record);
        }
        if (!isMessageFromSqs(record)) {
            activePartitions.remove(topicPartition);
            revokedPartitionRefreshCountMap.remove(topicPartition);
        }
    }

    /**
     * Catch any errors that occur as part of message processing and send them to the backoff function.
     *
     * @param err               Encountered error
     * @param messageHolder     The message holder
     * @return Completable
     */
    private Completable handleProcessingError(Throwable err, MessageHolder messageHolder) {
        if (err instanceof MPFWaitCycleException) {
            return Completable.error(err);
        }
        logger.error("Processor encountered an error while processing a record from partition "
                + messageHolder.getTopicPartition(), err);
        if (MPFErrorHandlingUtil.isS3ThrottlingException(err)) {
            s3ThrottlingExceptionCounter.increment();
        }
        messageHolder.getConsumerRecord().getDelegate().record().headers().add(S3_EXCEPTION_ENCOUNTERED_HEADER,
                TRUE.toString().getBytes(StandardCharsets.UTF_8));
        return backoffFunction.apply(List.of(messageHolder.getConsumerRecord()));
    }

    /**
     * Catch any errors that occur when trying to send errors to SQS backoff function.
     *
     * @param err           Error encountered when trying to send message to SQS
     * @param messageHolder Message holder of record that failed to send to SQS
     */
    private void handleSqsPublishError(Throwable err, MessageHolder messageHolder) {
        KafkaConsumerRecord<String, String> record = messageHolder.getConsumerRecord();
        if (MPFSqsClient.isSqsSendErrorRetryable(err)) {
            metricRegistry.counter(ProcessingManager.class, SQS_SEND_MESSAGE_ERROR_RETRY_COUNTER,
                    Pair.of(SQS_SEND_MESSAGE_RETRY_COUNT_TAG,
                            getRetryCountTagValue(messageHolder.incrementCurrentRetryCount()))).increment();
            logger.error("Error encountered processing record with offset of " + messageHolder.offset()
                    + " from partition " + messageHolder.getTopicPartition() + ". This message will be re-processed "
                    + "to avoid data loss. This is retry " + messageHolder.getCurrentRetryCount(), err);
            getWorkQueueManager(record).onProcessingError(messageHolder);
        } else {
            logger.error("Error encountered processing record with offset of " + messageHolder.offset()
                    + " from partition " + messageHolder.getTopicPartition() + ". To avoid"
                    + " blocking further processing from this partition, this message will be skipped", err);
            metricRegistry.counter(ProcessingManager.class, SQS_SEND_MESSAGE_ERROR_SKIP_COUNTER).increment();
            offsetManager.onCompletedProcessing(messageHolder);
            getWorkQueueManager(record).onCompletedProcessing(record);
        }
    }

    /**
     * Get string tag value indicating number of times message has been retried
     *
     * @param retryCount Number of retries
     * @return Tag value for number of retries
     */
    public static String getRetryCountTagValue(int retryCount) {
        if (retryCount <= 10) {
            return String.valueOf(retryCount);
        } else if (retryCount <= 100) {
            int lowerBound = ((retryCount - 1) / 10) * 10 + 1;
            int upperBound = lowerBound + 9;
            return lowerBound + "-" + upperBound;
        } else {
            return "100+";
        }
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
        stopSignal.onNext(true);
        try {
            if (Objects.nonNull(processorCountdownLatch)) {
                processorCountdownLatch.await(maxMessageProcessingTimeInMins, TimeUnit.MINUTES);
            }
        } catch (InterruptedException ignored) {
            // Ignore interruption in processor while shutting down
        }
        processorsCompositeDisposable.dispose();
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

        acquireLockForActivePartitions(revokedPartitions)
                .doOnComplete(this::startTimerToRefreshPartitionLocks)
                .subscribeOn(Schedulers.io())
                .subscribe();
    }

    /**
     * Check set of partitions to determine if they are active in the processingManager or the offsetManager.
     * If a partition is not active, but exists in revokedPartitionRefreshCountMap, remove it.
     * If a partition is active, acquire the lock for it.
     *
     * @param partitionsToCheck Partitions to check if active
     * @return Completable
     */
    private Completable acquireLockForActivePartitions(Set<TopicPartition> partitionsToCheck) {
        Set<TopicPartition> offsetManagerActivePartitions = offsetManager.getActivePartitions();
        Map<Boolean, Set<TopicPartition>> activeAndNotActivePartitions = partitionsToCheck.stream()
                .collect(Collectors.groupingBy(
                        partition -> activePartitions.contains(partition)
                                || offsetManagerActivePartitions.contains(partition),
                        Collectors.toSet()));

        if (Objects.nonNull(activeAndNotActivePartitions.get(false))) {
            activeAndNotActivePartitions.get(false)
                    .stream().filter(revokedPartitionRefreshCountMap::containsKey)
                    .forEach(revokedPartitionRefreshCountMap::remove);
        }

        if (Objects.nonNull(activeAndNotActivePartitions.get(true))) {
            return Observable.fromIterable(activeAndNotActivePartitions.get(true))
                    .flatMapCompletable(this::acquirePartitionLock, true);
        }
        return Completable.complete();
    }

    /**
     * Acquire lock for the given partition.
     *
     * @param partition Partition to acquire lock for
     * @return Completable
     */
    private Completable acquirePartitionLock(TopicPartition partition) {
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
                }).ignoreElement();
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
                    .flatMapCompletable(ign -> acquireLockForActivePartitions(revokedPartitionRefreshCountMap.keySet()))
                    .subscribeOn(Schedulers.io())
                    .doOnComplete(() -> logger.debug(() -> "Completed refreshing locks for revoked partitions."))
                    .doOnDispose(() -> logger.debug(() -> "Stopped refreshing locks for revoked partitions."))
                    .subscribe();
        }
    }
}
