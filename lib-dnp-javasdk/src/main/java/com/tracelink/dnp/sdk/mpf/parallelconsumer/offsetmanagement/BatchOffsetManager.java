/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.offsetmanagement;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.MessageContext;
import com.tracelink.dnp.adminutils.tracing.LocalOTelContextMap;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MPFKafkaClient;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MessageHolder;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.ProcessingManager;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.micrometer.core.instrument.Counter;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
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
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.doesConsumerRecordContainHeader;
import static com.tracelink.dnp.sdk.mpf.kafka.OffsetTracker.PRE_COMMIT_HOOK_S3_RATE_LIMIT_HEADER;
import static com.tracelink.dnp.sdk.mpf.parallelconsumer.ProcessingManager.getRetryCountTagValue;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.isS3ThrottlingException;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.buildSendSpanContextByMessageProcessingIdMap;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.endSpan;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_S3_THROTTLING_ERROR_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.SQS_SEND_MESSAGE_ERROR_RETRY_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.SQS_SEND_MESSAGE_ERROR_SKIP_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.SQS_SEND_MESSAGE_RETRY_COUNT_TAG;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getMessageBackoffMs;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getMessageRetries;
import static java.lang.Boolean.TRUE;

/**
 * Offset manager for batch processing enabled.
 * <p>
 * Created by Alex Stucki on 07JUL2025
 */
public class BatchOffsetManager extends OffsetManager {
    private static final String RETRY_ERROR_MESSAGE_FORMAT = "%s failed, on retry %d";
    private static final String PRE_COMMIT_HOOK_METHOD_NAME = "preCommitHook";
    static final int BACKPRESSURE_MULTIPLIER = 2;
    private final long batchIntervalMillisec;
    private final int batchMaxSize;
    private final LinkedMap<TopicPartition, ConcurrentLinkedDeque<MessageHolder>> processedMessageQueueByPartition;
    private final AtomicBoolean commitInProgress;
    private final AtomicBoolean isPausedForBackpressure;
    private final AtomicInteger messagesReadyToCommit;
    private final TLMessagePipeline messagePipeline;
    private Long batchIntervalTimerId;
    private final Counter s3ThrottlingExceptionCounter;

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
        this.s3ThrottlingExceptionCounter = metricRegistry.counter(this.getClass(),
                MESSAGE_S3_THROTTLING_ERROR_COUNTER);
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
                    (partition) -> new ConcurrentLinkedDeque<>()).add(messageHolder);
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
        .flatMap(messageHolders -> sendFailedMessagesToSqs(vertx, messageHolders)
                .andThen(Completable.defer(() -> publishCoupledRequestMessages(vertx, messageHolders)))
                .toSingleDefault(messageHolders))
        .flatMapCompletable(messageHolders -> Observable.fromIterable(messageHolders)
                // Set message state in memcached and mark as ready to commit
                .flatMapCompletable(messageHolder -> Optional.ofNullable(messageHolder.getMessageAdapter())
                        .map(MessageAdapter::setMessageStateInMemcached).orElse(Completable.complete())
                        .onErrorComplete()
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
        ConcurrentLinkedDeque<MessageHolder> currentQueue;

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
                    ConcurrentLinkedDeque<MessageHolder> partiallyUsedQueue = currentQueue;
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
                        logger.debug("MPF_BATCH: About to call preCommitHook on messages: {}",
                                messageIdTypePairs.toString());
                        var dnpContextRx = (DnpContextRx) context;
                        return Completable.defer(() -> processor.preCommitHook(dnpContextRx, messageIdTypePairs))
                                // Indefinite retries for non-s3 throttling errors.
                                .retryWhen(buildInfiniteRetry(PRE_COMMIT_HOOK_METHOD_NAME))
                                // Limited retries for s3 throttling errors.
                                .retryWhen(buildS3ThrottlingRetry());
                    }
                    return Completable.complete();
                    // Continuation of indefinite retries for non-s3 throttling errors.
                }).retryWhen(buildInfiniteRetry(PRE_COMMIT_HOOK_METHOD_NAME))
                .onErrorResumeNext(err -> {
                    messageHolders.forEach(messageHolder -> Optional.ofNullable(messageHolder.getMessageAdapter())
                            .ifPresent(MessageAdapter::setErrorMessageState));
                    if (isS3ThrottlingException(err)) {
                        logger.warn("S3 rate-limiting exception encountered during preCommitHook"
                                        + ", will send batch of {} messages to SQS to backoff and retry",
                                messageHolders.size());
                        s3ThrottlingExceptionCounter.increment();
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
     * Publish any coupled request messages to Kafka that are attached to the given message holders.
     * If there is an error publishing to Kafka, will infinitely retry.
     *
     * @param messageHolders Holders of messages that have been processed by preCommitHook with messages to publish
     * @return Completable once any outgoing coupled request messages have successfully been published to Kafka.
     */
    private Completable publishCoupledRequestMessages(Vertx vertx, List<MessageHolder> messageHolders) {
        return Observable.fromIterable(messageHolders)
                .filter(holder -> CollectionUtils.isNotEmpty(holder.getOutgoingMessages()))
                .flatMapCompletable(holder -> Completable.defer(() ->
                                publishKafkaMessages(vertx, holder)
                                .doOnError(err -> logger.error("Failed to publish messages to Kafka after "
                                        + "preCommitHook for message with id " + holder.getMessageProcessingId()
                                        + ", retrying.", err)))
                        .retryWhen(buildInfiniteRetry("publishCoupledRequestMessages")));
    }

    /**
     * Publish a list of messages.
     *
     * @param holder message holder
     * @return Completable
     */
    private Completable publishKafkaMessages(Vertx vertx, MessageHolder holder) {
        var messageAdapter = holder.getMessageAdapter();
        var messageLogger = messageAdapter.getMessageLogger();
        var openTelemetryClient = new TLOpenTelemetryClientVertxImpl(vertx, messageLogger);
        var parentLP = ((Message) messageAdapter.getMessage()).getContext().getHeaders().getLicensePlate();
        Map<String, Message> s3KeyToMessageMap = holder.getOutgoingMessages().stream()
                .map(wrapper -> Json.decodeValue(wrapper.getKafkaMessageJson(), Message.class)
                        .onFailure(err -> messageLogger.warn("Failed to decode outgoing coupled request message for "
                                + "tracing. Span will be skipped for s3MessageKey " + wrapper.getS3MessageKey(), err))
                        .map(message -> Pair.of(wrapper.getS3MessageKey(), message)))
                .filter(Try::isSuccess)
                .map(Try::get)
                .collect(Collectors.toMap(Pair::getLeft, Pair::getRight, (first, second) -> first));
        List<MPFPayloadBase> outgoingMessages = s3KeyToMessageMap.values().stream()
                .map(message -> (MPFPayloadBase) message)
                .collect(Collectors.toList());
        outgoingMessages.stream()
                .map(payload -> (Message) payload)
                .forEach(outgoingMessage -> {
                    String lp = Optional.ofNullable(outgoingMessage.getContext())
                            .map(MessageContext::getHeaders)
                            .map(HeadersInternalRequestHeaderV2::getLicensePlate)
                            .orElse("");
                    messageLogger.info("MPF_BATCH_TRACING: Starting send span before Kafka publish. lp: {}, "
                                    + "messageType: {}, messageService: {}, otelContext: {}",
                            lp,
                            outgoingMessage.getMessageType(),
                            outgoingMessage.getMessageService(),
                            LocalOTelContextMap.get(lp));
                });
        var processingIdToSpanContextMap = buildSendSpanContextByMessageProcessingIdMap(
                messageAdapter, outgoingMessages, openTelemetryClient);
        return Observable.fromIterable(holder.getOutgoingMessages())
                .flatMapCompletable(kafkaMsgWrapper -> {
                    return MPFKafkaProducer.getInstance().publishKafkaMessage(kafkaMsgWrapper)
                            .doOnEvent(ex -> {
                                var outgoingMessage = s3KeyToMessageMap.get(kafkaMsgWrapper.getS3MessageKey());
                                if (Objects.nonNull(outgoingMessage)) {
                                    var spanContext =
                                            processingIdToSpanContextMap.get(outgoingMessage.getMessageProcessingId());
                                    if (Objects.nonNull(spanContext)
                                            && Objects.nonNull(spanContext.getOperation())) {
                                        String lp = Optional.ofNullable(outgoingMessage.getContext())
                                                .map(MessageContext::getHeaders)
                                                .map(HeadersInternalRequestHeaderV2::getLicensePlate)
                                                .orElse("");
                                        messageLogger.info("MPF_BATCH_TRACING: Ending send span after Kafka publish. "
                                                        + "parentLp: {}, lp: {}, messageType: {}, messageService: {}, "
                                                        + "otelContextParent: {}, otelContextCurrent: {}",
                                                parentLP, lp,
                                                outgoingMessage.getMessageType(),
                                                outgoingMessage.getMessageService(),
                                                LocalOTelContextMap.get(parentLP),
                                                LocalOTelContextMap.get(lp));
                                        endSpan(openTelemetryClient, messageLogger,
                                                spanContext.getOperation(),
                                                spanContext.getOpInfo(), ex);
                                    }
                                }
                            })
                            .andThen(Completable.defer(() ->
                                    MPFController.tagFileIfNeeded(holder.getMessageAdapter(), kafkaMsgWrapper)));
                }).andThen(Completable.fromAction(() -> {
                    if (Objects.nonNull(parentLP)) {
                        messageLogger.info("MPF_BATCH_TRACING: Removing OTel context map entry. lp: {}, "
                                        + "messageType: {}, messageService: {}, otelContext: {}",
                                parentLP,
                                messageAdapter.getMessageType(),
                                messageAdapter.getMessageService(),
                                LocalOTelContextMap.get(parentLP));
                        LocalOTelContextMap.remove(parentLP);
                    }
                }));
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
     * @param methodName Name of method that failed to infinitely retry to customize error message.
     * @return Exponential retry
     */
    private ExponentialRetryRx buildInfiniteRetry(String methodName) {
        return ExponentialRetryRx.builder().withExponentialDelay(
                        getMessageBackoffMs(), 1.5)
                .withFailOnExceptionCheck(S3Exception.class,
                        MPFErrorHandlingUtil::isS3ThrottlingException)
                .withDoOnError((err, retryCount) ->
                        logger.error(String.format(RETRY_ERROR_MESSAGE_FORMAT, methodName, retryCount), err))
                .build();
    }

    /**
     * If any messages failed due to s3 throttling, send to SQS.
     *
     * @param messageHolders Messages
     * @return Completable
     */
    private Completable sendFailedMessagesToSqs(Vertx vertx, List<MessageHolder> messageHolders) {
        return Single.fromCallable(() -> messageHolders
                .stream().map(MessageHolder::getConsumerRecord)
                .filter(record -> doesConsumerRecordContainHeader(record, PRE_COMMIT_HOOK_S3_RATE_LIMIT_HEADER))
                .collect(Collectors.toList()))
                .flatMapCompletable(failedMessages -> {
                    if (failedMessages.isEmpty()) {
                        return Completable.complete();
                    } else {
                        return messagePipeline.getPipelineManager().handleSqsRateLimitError(failedMessages)
                                .onErrorResumeNext(err -> handleSqsSendError(vertx, messageHolders, err));
                    }
                });

    }

    /**
     * Handle error sending messages to SQS by either re-queueing or skipping messages.
     * If skipping messages, will first publish any outgoing messages to reduce data loss.
     *
     * @param messageHolders MessageHolders in batch that failed to send to SQS
     * @param err            Encountered error
     * @return Completable error of encountered error
     */
    private Completable handleSqsSendError(Vertx vertx, List<MessageHolder> messageHolders, Throwable err) {
        if (!MPFSqsClient.isSqsSendErrorRetryable(err)) {
            List<MessageHolder> skippedMessages = messageHolders.stream()
                    .filter(holder -> doesConsumerRecordContainHeader(holder.getConsumerRecord(),
                            PRE_COMMIT_HOOK_S3_RATE_LIMIT_HEADER))
                    .collect(Collectors.toList());
            List<String> skippedMessageIds = skippedMessages.stream()
                    .map(MessageHolder::getMessageProcessingId)
                    .filter(Optional::isPresent)
                    .map(Optional::get)
                    .collect(Collectors.toList());
            // Log message ids being skipped to make it easier to replay if needed
            logger.error("Error sending the message(s) to SQS for backoff. Batch will be "
                    + "skipped to avoid blocking further processing. Message processing ids that will be skipped are: "
                    + skippedMessageIds, err);
            metricRegistry.counter(ProcessingManager.class, SQS_SEND_MESSAGE_ERROR_SKIP_COUNTER)
                    .increment(skippedMessages.size());
            return publishCoupledRequestMessages(vertx, messageHolders)
                    .andThen(Completable.defer(() -> Completable.error(err)));
        } else {
            requeueMessages(messageHolders, err);
            return Completable.error(err);
        }
    }

    /**
     * Take the failed list of MessageHolders and sort it into a map of TopicPartition to an ordered list of
     * MessageHolders sorted from the highest offset to lowest; Then iterate each list to put the MessageHolders back
     * into the processedMessageQueueByPartition queue with the lowest offset ending up at the head of the queue.
     *
     * @param messageHolders    MessageHolders in the batch
     * @param err               Encountered error
     */
    private void requeueMessages(List<MessageHolder> messageHolders, Throwable err) {
        logger.error("Error sending the message(s) to SQS for backoff. Batch will be "
                + "re-queued for reprocessing", err);
        incrementSqsSendRetryMetrics(messageHolders);
        messageHolders.forEach(message -> message.getConsumerRecord().getDelegate().record().headers()
                .remove(PRE_COMMIT_HOOK_S3_RATE_LIMIT_HEADER));

        Map<TopicPartition, List<MessageHolder>> orderedMessages = messageHolders
                .stream()
                .collect(Collectors.groupingBy(MessageHolder::getTopicPartition,
                        Collectors.collectingAndThen(Collectors.toList(), list -> {
                            list.sort((m1, m2) -> Long.compare(
                                    m2.getConsumerRecord().offset(),
                                    m1.getConsumerRecord().offset()
                            ));
                            return list;
                        })));
        synchronized (processedMessageQueueByPartition) {
            orderedMessages.forEach((topicPartition, messages) -> {
                ConcurrentLinkedDeque<MessageHolder> queue =
                        processedMessageQueueByPartition.computeIfAbsent(topicPartition,
                                tp -> new ConcurrentLinkedDeque<>());

                for (int i = 0; i < messages.size(); i++) {
                    queue.addFirst(messages.get(i));
                }
            });
        }

        messagesReadyToCommit.addAndGet(messageHolders.size());
    }

    /**
     * Increment counters for each tag value based on number of times each message in failed batch has been retried.
     *
     * @param failedMessages Messages in batch that failed to send to SQS.
     */
    private void incrementSqsSendRetryMetrics(List<MessageHolder> failedMessages) {
        Map<String, Long> retryCountTagValueCounts = failedMessages.stream()
                .map(messageHolder -> getRetryCountTagValue(messageHolder.incrementCurrentRetryCount()))
                .collect(Collectors.groupingBy(
                        tagValue -> tagValue,
                        Collectors.counting()
                ));
        retryCountTagValueCounts.forEach((tagValue, count) ->
                metricRegistry.counter(ProcessingManager.class, SQS_SEND_MESSAGE_ERROR_RETRY_COUNTER,
                        Pair.of(SQS_SEND_MESSAGE_RETRY_COUNT_TAG, tagValue)).increment(count));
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
