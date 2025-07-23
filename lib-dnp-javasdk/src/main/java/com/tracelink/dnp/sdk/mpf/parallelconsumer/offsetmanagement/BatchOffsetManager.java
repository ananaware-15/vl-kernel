/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.offsetmanagement;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MPFKafkaClient;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MessageHolder;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.collections4.map.LinkedMap;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.doesConsumerRecordContainHeader;
import static com.tracelink.dnp.sdk.mpf.kafka.OffsetTracker.PRE_COMMIT_HOOK_S3_RATE_LIMIT_HEADER;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.isS3ThrottlingException;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getMessageBackoffMs;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getMessageRetries;
import static java.lang.Boolean.TRUE;

/**
 * Offset manager for batch processing enabled.
 *
 * Created by Alex Stucki on 07JUL2025
 */
public class BatchOffsetManager extends OffsetManager {

    static final int BACKPRESSURE_MULTIPLIER = 2;
    private final long batchIntervalMillisec;
    private final int batchMaxSize;
    private final LinkedMap<TopicPartition, ConcurrentLinkedQueue<MessageHolder>> processedMessageQueueByPartition;
    private final AtomicBoolean commitInProgress;
    private final AtomicBoolean isPausedForBackpressure;
    private final AtomicInteger messagesReadyToCommit;
    private final TLMessagePipeline messagePipeline;
    private Long batchIntervalTimerId;

    /**
     * Constructor.
     *
     * @param messagePipeline   The owning message pipeline
     * @param mpfKafkaClient    Kafka client
     * @param metricRegistry    Metric registry
     */
    public BatchOffsetManager(TLMessagePipeline messagePipeline, MPFKafkaClient mpfKafkaClient,
                              DefaultMetricRegistry metricRegistry) {
        super(messagePipeline.getPipelineManager().getVertx(), messagePipeline.getConfig().getParallelConsumer(),
                mpfKafkaClient, messagePipeline.getMpfSqsClient(), metricRegistry,
                messagePipeline.getMpfKafkaConfig().getConsumerGroupName(),
                messagePipeline.getPipelineManager().getContextLogger().createChildLogger());

        ParallelConsumer consumerConfig = messagePipeline.getConfig().getParallelConsumer();
        this.batchIntervalMillisec = Long.valueOf(consumerConfig.getBatchIntervalMillisec());
        this.batchMaxSize = consumerConfig.getBatchMaxSize();
        this.commitInProgress = new AtomicBoolean(false);
        this.isPausedForBackpressure = new AtomicBoolean(false);
        this.messagesReadyToCommit = new AtomicInteger(0);
        this.messagePipeline = messagePipeline;
        this.processedMessageQueueByPartition = new LinkedMap<>();
    }

    @Override
    public synchronized void init() {
        super.init();

        batchIntervalTimerId = vertx.setPeriodic(batchIntervalMillisec, id -> {
            batchCommitIfNeeded().subscribeOn(Schedulers.io()).subscribe();
        });
    }

    @Override
    public Set<TopicPartition> getActivePartitions() {
        return processedMessageQueueByPartition.keySet();
    }

    /**
     * Add message to messagesReadyToCommit, but do not call super to commit offset to redis/kafka.
     * Call batchCommitIfNeeded() if messagesReadyToCommit is larger than maxBatchSize
     *
     * @param messageHolder Holder containing consumer record
     */
    @Override
    public void onCompletedProcessing(MessageHolder messageHolder) {
        synchronized (processedMessageQueueByPartition) {
            processedMessageQueueByPartition.computeIfAbsent(messageHolder.getTopicPartition(),
                    (partition) -> new ConcurrentLinkedQueue<>()).add(messageHolder);
        }
        if (messagesReadyToCommit.addAndGet(1) >= batchMaxSize) {
            if (messagesReadyToCommit.get() >= BACKPRESSURE_MULTIPLIER * batchMaxSize
                    && isPausedForBackpressure.compareAndSet(false, true)) {
                messagePipeline.pauseAllConsumers(TLMessagePipeline.PauseType.BATCH_PROCESSING_BACKPRESSURE)
                        .doOnError(err -> {
                            isPausedForBackpressure.compareAndSet(true, false);
                            logger.error("Error pausing consumers for batch processing backpressure. Error will be"
                                            + " swallowed and messages ready to commit will continue to build until pre"
                                            + " commit hooks are executed, or consumers are paused successfully",
                                    err);
                        })
                        .onErrorComplete()
                        .subscribeOn(Schedulers.io())
                        .subscribe();
            }
            batchCommitIfNeeded().subscribeOn(Schedulers.io()).subscribe();
        }
    }

    /**
     * Perform a batch commit if needed. Resume message processing after processing batch if it is paused and in a
     * state to resume.
     *
     * @return Completable
     */
    private Completable batchCommitIfNeeded() {
        return Single.defer(() -> Single.fromCallable(() ->
                        messagesReadyToCommit.get() > 0 && commitInProgress.compareAndSet(false, true)))
                .flatMapCompletable(isCommitNeeded -> {
                    if (isCommitNeeded) {
                        return executeBatch().doFinally(() -> commitInProgress.set(false));
                    } else {
                        return Completable.complete();
                    }
                })
                .doOnComplete(() -> {
                    if (messagesReadyToCommit.get() < batchMaxSize
                            && isPausedForBackpressure.compareAndSet(true, false)) {
                        messagePipeline.resumeAllConsumers(TLMessagePipeline.PauseType.BATCH_PROCESSING_BACKPRESSURE)
                                .doOnError(err -> {
                                    isPausedForBackpressure.compareAndSet(false, true);
                                    logger.error("Error resuming consumers after batch "
                                            + "processing backpressure pause. Consumers will attempt to resume again "
                                            + "after " + batchIntervalMillisec
                                            + " ms or after reaching batchMaxSize of " + batchMaxSize, err);
                                })
                                .subscribeOn(Schedulers.io())
                                .subscribe();
                    }
                });
                //.doFinally(() -> commitInProgress.set(false));
    }

    /**
     * Execute a batch. Mark messages as ready to commit and set their message state after the batch executes.
     *
     * @return Completable
     */
    private Completable executeBatch() {
        if (processedMessageQueueByPartition.isEmpty()) {
            return Completable.complete();
        }
        return Single.fromCallable(() -> {
            List<MessageHolder> batch = pollMessageBatch();
            Map<TLMessageProcessor, List<MessageHolder>> messageMap = new ConcurrentHashMap<>();
            // Group messages by processor for preCommitHook
            batch.forEach(messageHolder -> messageHolder.getHandlers().forEach(processor ->
                    messageMap.computeIfAbsent(processor, (proc) -> new ArrayList<>()).add(messageHolder)));
            logger.debug("Executing batch commit for {} messages and {} handlers", batch.size(), messageMap.size());
            return Pair.of(batch, messageMap);
        }).flatMap(recordListHandlerMapPair ->
                Observable.fromIterable(recordListHandlerMapPair.getRight().entrySet())
                        // For each v2 processor, invoke preCommitHook
                        .filter(entry -> entry.getKey() instanceof DnpBaseMessageProcessorV2)
                        .map(entry -> Pair.of((DnpBaseMessageProcessorV2<?>) entry.getKey(), entry.getValue()))
                        .flatMapCompletable(entry -> invokePreCommitHook(entry.getKey(), entry.getValue()))
                        .toSingleDefault(recordListHandlerMapPair.getKey()))
        // Send any s3-throttled messages to SQS
        .flatMap(messageHolders -> sendFailedMessagesToSqs(messageHolders)
                .toSingleDefault(messageHolders))
        .flatMapCompletable(messageHolders -> Observable.fromIterable(messageHolders)
                // Set message state in redis and mark as ready to commit
                .flatMapCompletable(messageHolder -> Optional.ofNullable(messageHolder.getMessageAdapter())
                        .map(MessageAdapter::setMessageStateInRedis).orElse(Completable.complete())
                        .doOnComplete(() -> markMessageAsReadyToCommit(messageHolder))));
    }

    /**
     * Tell the offsetManager the message is ready to commit.
     *
     * @param messageHolder Message holder containing record ready to commit
     */
    private void markMessageAsReadyToCommit(MessageHolder messageHolder) {
        super.onCompletedProcessing(messageHolder);
    }

    /**
     * Poll up to batchMaxSize messages from messageQueues of processed messages.
     * Synchronizes on map of processed messages to prevent concurrent modification issues.
     *
     * @return Up to batchMaxSize of messages to batch commit.
     */
    private List<MessageHolder> pollMessageBatch() {
        logger.debug("Polling up to {} messages from message queues", batchMaxSize);
        List<MessageHolder> messageBatch = new ArrayList<>();
        TopicPartition currentPartition;
        ConcurrentLinkedQueue<MessageHolder> currentQueue;

        synchronized (processedMessageQueueByPartition) {
            currentPartition = processedMessageQueueByPartition.firstKey();
            currentQueue = processedMessageQueueByPartition.get(currentPartition);
        }
        // Synchronize on partitionToMessage map because will be (re)moving partition entries which may
        // have other messages that finished processing and will need to be added.
        int remainingBatchSize = batchMaxSize;
        while (remainingBatchSize > 0 && currentQueue != null) {
            TopicPartition nextPartition;
            synchronized (processedMessageQueueByPartition) {
                nextPartition = processedMessageQueueByPartition.nextKey(currentPartition);
                processedMessageQueueByPartition.remove(currentPartition);
            }
            int currentQueueSize = currentQueue.size();
            if (currentQueueSize <= remainingBatchSize) {
                logger.debug("Polled all {} processed messages from {}", currentQueueSize, currentPartition);
                messageBatch.addAll(currentQueue);
            } else {
                logger.debug("Polled {} of {} processed messages from {}, adding partition back to end of map",
                        remainingBatchSize, currentQueueSize, currentPartition);
                // If still messages left in the queue, add it to end of processedMessageMap to avoid
                // potentially starving later partitions
                for (int i = 0; i < remainingBatchSize; i++) {
                    messageBatch.add(currentQueue.poll());
                }
                synchronized (processedMessageQueueByPartition) {
                    ConcurrentLinkedQueue<MessageHolder> partiallyUsedQueue = currentQueue;
                    processedMessageQueueByPartition.computeIfPresent(currentPartition, (partition, queue) -> {
                        partiallyUsedQueue.addAll(queue);
                        return partiallyUsedQueue;
                    });
                    processedMessageQueueByPartition.put(currentPartition, currentQueue);
                }
            }
            currentPartition = nextPartition;
            if (currentPartition == null) {
                break;
            }
            synchronized (processedMessageQueueByPartition) {
                currentQueue = processedMessageQueueByPartition.get(currentPartition);
            }
            remainingBatchSize = batchMaxSize - messageBatch.size();
        }
        messagesReadyToCommit.getAndAdd(-1 * messageBatch.size());
        return messageBatch;
    }

    // create preCommitHook context and call preCommitHook with error handling

    /**
     * Invoke the pre commit hook for a given processor and a batch of messages.
     *
     * @param processor         Processor to invoke pre commit hook for
     * @param messageHolders    Message holders containing messages in the batch
     * @return  Completable
     */
    private Completable invokePreCommitHook(DnpBaseMessageProcessorV2<?> processor,
                                            List<MessageHolder> messageHolders) {
        List<Pair<String, String>> messageIdTypePairs = messageHolders.stream()
                .map(MessageHolder::getMessageProcessingIdTypePair)
                .collect(Collectors.toList());
        return processor.buildTlContextForPreCommitHook(processor.getBuilderType(),
                        messagePipeline.getPipelineManager().getContextReqs(), logger)
                .flatMapCompletable(context -> {
                    if (context instanceof DnpContextRx) {
                        logger.info("MPF_BATCH: About to call preCommitHook on messages: {}",
                                messageIdTypePairs.toString());
                        var dnpContextRx = (DnpContextRx) context;
                        return Completable.defer(() -> processor.preCommitHook(dnpContextRx, messageIdTypePairs))
                                // Indefinite retries for non-s3 throttling errors.
                                .retryWhen(buildInfiniteRetry())
                                // Limited retries for s3 throttling errors.
                                .retryWhen(buildS3ThrottlingRetry());
                    }
                    return Completable.complete();
                    // Continuation of indefinite retries for non-s3 throttling errors.
                }).retryWhen(buildInfiniteRetry())
                .onErrorResumeNext(err -> {
                    messageHolders.forEach(messageHolder -> Optional.ofNullable(messageHolder.getMessageAdapter())
                            .ifPresent(MessageAdapter::setErrorMessageState));
                    if (isS3ThrottlingException(err)) {
                        logger.warn("S3 rate-limiting exception encountered during preCommitHook"
                                        + ", will send batch of {} messages to SQS to backoff and retry",
                                messageHolders.size());
                        //kafkaConsumer.incrementS3ThrottlingExceptionCounter();
                        // Mark any s3-throttled messages to send to SQS
                        return Completable.fromAction(() -> messageHolders
                                .forEach(holder -> holder.getConsumerRecord().getDelegate().record().headers()
                                        .add(PRE_COMMIT_HOOK_S3_RATE_LIMIT_HEADER, TRUE
                                                .toString().getBytes(StandardCharsets.UTF_8))));
                    }
                    return Completable.error(err);
                });
    }

    /**
     * Build exponential backoff for S3 throttling errors. Will use in-pod retry settings.
     *
     * @return Exponential retry
     */
    private ExponentialRetryRx buildS3ThrottlingRetry() {
        return ExponentialRetryRx.builder()
                .withExponentialDelay(getMessageBackoffMs(), 1.5)
                .withMaximumRetryCount(getMessageRetries())
                .withFailOnExceptionCheck(Throwable.class, throwable ->
                        !isS3ThrottlingException(throwable))
                .withDoOnError((err, retryCount) -> logger.error("preCommitHook failed due to S3 throttling,"
                        + " on retry " + retryCount + " of " + getMessageRetries(), err))
                .build();
    }

    /**
     * Build infinite retry for exceptions encountered executing the batch.
     *
     * @return Exponential retry
     */
    private ExponentialRetryRx buildInfiniteRetry() {
        return ExponentialRetryRx.builder().withExponentialDelay(
                        getMessageBackoffMs(), 1.5)
                .withFailOnExceptionCheck(S3Exception.class,
                        MPFErrorHandlingUtil::isS3ThrottlingException)
                .withDoOnError((err, retryCount) -> logger.error("preCommitHook failed, on retry " + retryCount, err))
                .build();
    }

    /**
     * If any messages failed due to s3 throttling, send to SQS.
     *
     * @param messageHolders Messages
     * @return Completable
     */
    private Completable sendFailedMessagesToSqs(List<MessageHolder> messageHolders) {
        List<KafkaConsumerRecord<String, String>> failedMessages = messageHolders
                .stream().map(MessageHolder::getConsumerRecord)
                .filter(record -> doesConsumerRecordContainHeader(record, PRE_COMMIT_HOOK_S3_RATE_LIMIT_HEADER))
                .collect(Collectors.toList());
        if (failedMessages.isEmpty()) {
            return Completable.complete();
        } else {
            return messagePipeline.getPipelineManager().handleSqsRateLimitError(failedMessages);
        }
    }

    @Override
    public Completable shutdown() {
        return super.shutdown()
                .andThen(Completable.fromAction(() -> {
                    if (Objects.nonNull(batchIntervalTimerId)) {
                        vertx.cancelTimer(batchIntervalTimerId);
                    }
                })).onErrorComplete();
    }
}
