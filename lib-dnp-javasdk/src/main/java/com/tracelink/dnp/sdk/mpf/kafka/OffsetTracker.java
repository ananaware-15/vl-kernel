/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.google.common.collect.Sets;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.worldview.common.MPFBatchMetricRegistry;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.wv.common.util.Guid;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.json.Json;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.map.LinkedMap;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.MESSAGE_ID_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIPT_HANDLE_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.S3_EXCEPTION_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.doesConsumerRecordContainHeader;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.isS3ThrottlingException;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.EXECUTE_PRECOMMITHOOK_FAILURE_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.EXECUTE_PRECOMMITHOOK_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.POST_MESSAGE_PROCESS_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.PRECOMMITHOOK_TIMER;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getMessageBackoffMs;
import static com.tracelink.dnp.sdk.utils.EnvironmentUtils.getMessageRetries;
import static java.lang.Boolean.TRUE;

/**
 * The class that captures the sequence of messages based on their offset values.
 * In addition, it keeps track of the messages' status i.e. processed or not based on the number of pending
 * executing handlers.
 * The tracker will also have a commit pointer that tracks which message is eligible for commit.
 *
 */
public class OffsetTracker {
    private final LinkedMap<KafkaConsumerRecord<String, String>, MessageTracker> tracker = new LinkedMap<>();
    private KafkaConsumerRecord<String, String> commitPointer;
    private final Lock moveCommitPointerLock = new ReentrantLock();
    private final Semaphore pausePartitionsLock = new Semaphore(1, true);
    private final int trackerPauseSize;
    private static final int TRACKER_PAUSE_SIZE_DEFAULT = 50;
    private static final int BATCH_MAX_SIZE_DEFAULT = 100;
    private static final int BATCH_INTERVAL_MILLISEC_DEFAULT = 20000;
    private static final int TRACKER_RESUME_SIZE = 0;
    private static final Set<String> PRE_COMMIT_HOOK_LOCK = Sets.newConcurrentHashSet();
    private static final String PRE_COMMIT_HOOK_S3_RATE_LIMIT_HEADER = "PRE_COMMIT_HOOK_S3_RATE_LIMIT_HEADER";

    private final TLMessagePipeline tlMessagePipeline;
    private final MPFKafkaConsumer kafkaConsumer;
    private final int batchMaxSize;
    private final int batchIntervalMillisec;
    private AtomicInteger batchSizeCounter = new AtomicInteger();
    private AtomicBoolean isBackPressurePaused = new AtomicBoolean(false);
    private boolean isShutdown;
    private final ContextLogger contextLogger;
    private final MPFContextReqsCarrier contextReqs;
    private MPFBatchMetricRegistry mpfMetricRegistry;

    /**
     * Constructor for OffsetTracker
     *
     * @param kafkaConsumer      MPFKafkaConsumer
     * @param contextLogger      ContextLogger
     * @param messagePipeline    TLMessagePipeline containing the pipeling configuration
     */
    public OffsetTracker(MPFKafkaConsumer kafkaConsumer,
                         ContextLogger contextLogger, TLMessagePipeline messagePipeline) {
        this.tlMessagePipeline = messagePipeline;
        this.kafkaConsumer = kafkaConsumer;
        this.batchMaxSize = Optional.ofNullable(messagePipeline
                .getConfig()).map(c -> c.getBatchMaxSize())
                .orElse(BATCH_MAX_SIZE_DEFAULT);

        this.batchIntervalMillisec = Optional.ofNullable(messagePipeline
                        .getConfig()).map(c -> c.getBatchIntervalMillisec())
                .orElse(BATCH_INTERVAL_MILLISEC_DEFAULT);

        this.trackerPauseSize = Optional.ofNullable(messagePipeline
                        .getConfig()).map(c -> c.getTrackerPauseSize())
                .orElse(TRACKER_PAUSE_SIZE_DEFAULT);

        this.contextLogger = contextLogger;
        this.contextReqs = messagePipeline.getPipelineManager().getContextReqs();
        this.mpfMetricRegistry = new MPFBatchMetricRegistry(OffsetTracker.class,
                messagePipeline.getPipelineManager().getModuleContext());
        this.isShutdown = false;

        contextLogger.debug("MPF_BATCH: batchMaxSize: {}, batchIntervalMillisec: {}, trackerPauseSize: {}",
                this.batchMaxSize, this.batchIntervalMillisec, this.trackerPauseSize);

        // Use interval observal for time-based batch commits. Use delay errors to keep interval alive in case of error
        Observable.interval(this.batchIntervalMillisec, this.batchIntervalMillisec, TimeUnit.MILLISECONDS)
                .takeUntil(ign -> isShutdown)
                .flatMapCompletable(item -> wrapInMetricsCompletable(executePreCommitHookAndCommitRecords(Guid.type1(),
                        false), EXECUTE_PRECOMMITHOOK_TIMER), true)
                .onErrorResumeNext(err -> Completable.complete())
                .subscribeOn(Schedulers.io())
                .subscribe();
    }

    /**
     * Append record to the tracker
     *
     * @param consumerRecord kafka consumer record
     * @return Completable
     */
    public Single<KafkaConsumerRecord<String, String>> appendRecord(
            KafkaConsumerRecord<String, String> consumerRecord) {
        return Single.fromCallable(() -> {
            contextLogger.debug("MPF_BATCH: Append record to tracker {}",
                    String.format("%s:%s:%d", consumerRecord.topic(), consumerRecord.partition(),
                            consumerRecord.offset()));
            tracker.putIfAbsent(consumerRecord, null);
            return consumerRecord;
        })
                .observeOn(Schedulers.io())
                .flatMap(rec -> Single.fromCallable(() -> {
                    pausePartitionsLock.acquire();
                    contextLogger.debug("MPF_BATCH: appendRecord Value of isProcessing {} , trackerSize : {},"
                                    + " isBackPressurePaused : {}",
                            kafkaConsumer.isProcessing(), tracker.size(), isBackPressurePaused.get());
                    return tracker.size() > this.trackerPauseSize && !isBackPressurePaused.get();
                }).flatMap(shouldBackPressurePause -> {
                    if (shouldBackPressurePause) {
                        return Completable.fromAction(() -> isBackPressurePaused.getAndSet(true))
                                .andThen(Completable.defer(() -> kafkaConsumer.pauseMessageConsumption(true)))
                                .doOnComplete(() ->
                                        contextLogger.debug("MPF_BATCH:kafkaConsumer pausePartitions. isProcessing"
                                                        + " : {} , trackerSize : {}, isBackPressurePaused : {}",
                                                kafkaConsumer.isProcessing(), tracker.size(),
                                                isBackPressurePaused.get()))
                                .toSingleDefault(rec);
                    } else {
                        return Single.just(rec);
                    }
                }).doOnEvent((ign, err) -> pausePartitionsLock.release())
                        .doOnDispose(pausePartitionsLock::release));
    }

    /**
     * Update the record with Pair of messageProcessingId and Type
     * @param consumerRecord kafka consumer record
     * @param messageProcessingIdTypePair Pair of messageProcessingId and Type
     */
    public void updateRecordWithMessageId(KafkaConsumerRecord<String, String> consumerRecord,
                                                 Pair<String, String> messageProcessingIdTypePair) {
        contextLogger.debug("MPF_BATCH: Update record {} with value {}" , String.format("%s:%s:%d",
                consumerRecord.topic(), consumerRecord.partition(), consumerRecord.offset()),
                messageProcessingIdTypePair.toString());
        tracker.computeIfAbsent(consumerRecord, name -> new MessageTracker(messageProcessingIdTypePair));
    }

    /**
     * Mapping for record and handlers
     *
     * @param consumerRecord              consumer record
     * @param messageProcessorsPayloadMap map of message processors and payload base
     * @return messageProcessors and their payloads
     */
    public Single<Map<TLMessageProcessor, MPFPayloadBase>> setHandlers(
            KafkaConsumerRecord<String, String> consumerRecord,
            Map<TLMessageProcessor, MPFPayloadBase> messageProcessorsPayloadMap) {
        return Single.fromCallable(() -> {
            var messageTracker = tracker.get(consumerRecord);

            // This null pointer check is to handle the case when setHandlers is called from a fallback.
            // If the consumerRecord has already been processed in the actual flow, it may not exist in the tracker.
            if (messageTracker == null) {
                return messageProcessorsPayloadMap;
            }

            var messageProcessors = messageProcessorsPayloadMap.keySet();
            contextLogger.debug("MPF_BATCH: Set handlers for consumerRecord {}: {}",
                    String.format("%s:%s:%d", consumerRecord.topic(), consumerRecord.partition(),
                            consumerRecord.offset()),
                    messageProcessors.stream()
                            .map(TLMessageProcessor::getName).collect(Collectors.joining(","))
            );
            messageTracker.setHandlers(messageProcessors);
            messageTracker.setPendingHandlerCounter(messageProcessors.size());
            return messageProcessorsPayloadMap;
        });
    }

    /**
     * @see  OffsetTracker#postMessageProcessing(KafkaConsumerRecord, boolean)
     *
     * @param consumerRecord the record whose handler was just called on
     * @return Completable
     */
    public Completable postMessageProcessing(KafkaConsumerRecord<String, String> consumerRecord) {
        return wrapInMetricsCompletable(postMessageProcessing(consumerRecord, false),
                POST_MESSAGE_PROCESS_TIMER);
    }

    /**
     * Execute the following after processMessage in the handlers of a message has been executed:
     * 1. Set the counter to zero
     * 2. Check if the record is eligible for commit i.e. all records prior to this are eligible for commit by checking
     * if the previous record is eligible for commit
     *
     * @param consumerRecord the record whose handler was just called on
     * @param isSkipped Boolean to mark if this message needs to be skipped during the call to preCommitHook
     * @return Completable
     */
    public Completable postMessageProcessing(KafkaConsumerRecord<String, String> consumerRecord, boolean isSkipped) {

        moveCommitPointerLock.lock();
        contextLogger.debug("moveCommitPointerLock start postMessageProcessing");
        var currentMessageTracker = tracker.get(consumerRecord);
        var previousMessageTracker = tracker.previousKey(consumerRecord);

        if (currentMessageTracker == null && tracker.containsKey(consumerRecord)) {
            // Create a message tracker that will likely be skipped to avoid blocking the rest of the tracker.
            Message message = Json.decodeValue(consumerRecord.value(), Message.class);
            updateRecordWithMessageId(consumerRecord,
                    Pair.of(message.getMessageProcessingId(), message.getMessageType()));
            currentMessageTracker = tracker.get(consumerRecord);
        }

        // This null pointer check is to handle the case when postMessageProcessing is called from a fallback.
        // If the consumerRecord has already been processed in the actual flow, it may not exist in the tracker.
        if (currentMessageTracker == null) {
            contextLogger.debug("moveCommitPointerLock end postMessageProcessing");
            moveCommitPointerLock.unlock();
            return Completable.complete();
        }

        contextLogger.debug("MPF_BATCH: Post processing message for: {}, Tracker size: {}, "
                        + "Batch size counter: {}, Commit Pointer: {}, Previous Key: {}",
                currentMessageTracker.getMessageProcessingIdTypePair().toString(), tracker.size(),
                batchSizeCounter,
                commitPointer == null ? null : String.format("%s:%s:%d", commitPointer.topic(),
                        commitPointer.partition(), commitPointer.offset()),
                previousMessageTracker == null ? null : String.format("%s:%s:%d",
                        previousMessageTracker.topic(),
                        previousMessageTracker.partition(),
                        previousMessageTracker.offset()
                ));

        currentMessageTracker.setPendingHandlerCounter(0);
        currentMessageTracker.setReadyToCommit(true);
        currentMessageTracker.setSkipped(isSkipped);

        try {
            if ((previousMessageTracker == null && commitPointer == null)
                    || (previousMessageTracker.equals(commitPointer))) {
                moveCommitPointer(consumerRecord);
            }
        } finally {
            contextLogger.debug("moveCommitPointerLock end postMessageProcessing");
            moveCommitPointerLock.unlock();
        }
        if (batchSizeCounter.get() >= batchMaxSize) {
            var lock = Guid.type1();
            contextLogger.debug("MPF_BATCH: Triggering size based execution of preCommitHook with lock {}", lock);
            return wrapInMetricsCompletable(executePreCommitHookAndCommitRecords(lock, true),
                    EXECUTE_PRECOMMITHOOK_TIMER);
        } else {
            return Completable.complete();
        }
    }

    /**
     * Iterate through eligible records up until the batchMaxSize or the commitPointer, whichever comes first,
     * and build a map of handlers and their messages and a list of records to be committed, and then:
     * 1. Execute preCommitHook(s) across handlers
     * 2. Commit records through MPFKafkaConsumer
     */
    private Completable executePreCommitHookAndCommitRecords(String lockGuid, boolean isSizeBased) {
        if (tracker.size() == 0 || batchSizeCounter.get() == 0) {
            contextLogger.debug("MPF_BATCH: acquiring preCommitHook return without processing.tracker : {}, "
                    + "batchSizeCounter : {}", tracker.size(), batchSizeCounter.get());
            return Completable.complete();
        }

        return Single.just(lockGuid).map(guid -> {
            boolean lockAcquired = acquireLock(lockGuid);

            contextLogger.debug("MPF_BATCH: acquiring preCommitHook lock {} by Thread {}: {}, size-based: {}",
                    lockGuid, Thread.currentThread().getName(), lockAcquired, isSizeBased);
            var messageHandlers = new HashMap<TLMessageProcessor, List<KafkaConsumerRecord<String, String>>>();
            var consumerRecords = new ArrayList<KafkaConsumerRecord<String, String>>();
            Map<KafkaConsumerRecord<String, String>, Pair<String, String>> recordMessageIdTypeMap = new HashMap<>();
            if (lockAcquired && tracker.size() > 0 && batchSizeCounter.get() > 0) {
                contextLogger.debug("MPF_BATCH: Execute commit for {} messages starting from {} until {}",
                        batchSizeCounter.get(),
                        String.format("%s:%s:%d", tracker.firstKey().topic(), tracker.firstKey().partition(),
                                tracker.firstKey().offset()),
                        String.format("%s:%s:%d", commitPointer.topic(), commitPointer.partition(),
                                commitPointer.offset()));

                var currentMessage = tracker.firstKey();
                var firstMessage = currentMessage;
                var commitCounter = 0;
                moveCommitPointerLock.lock();

                if (tracker.get(firstMessage) == null) {
                    contextLogger.debug("MPF_BATCH: Another thread already processing {}. "
                                    + "Exiting executePreCommitHookAndCommitRecords",
                            String.format("%s:%s:%d", firstMessage.topic(), firstMessage.partition(),
                                    firstMessage.offset()));
                    moveCommitPointerLock.unlock();
                    contextLogger.debug("MPF_BATCH: releasing moveCommitPointer lock by Thread {}",
                            Thread.currentThread().getName());
                    return Triple.of(messageHandlers, recordMessageIdTypeMap, consumerRecords);
                }
                contextLogger.debug("moveCommitPointerLock start executePreCommitHookAndCommitRecords");
                contextLogger.debug("MPF_BATCH: acquiring moveCommitPointer lock by Thread {}",
                        Thread.currentThread().getName());

                try {
                    while (commitCounter < batchMaxSize) {
                        var isSkipped = tracker.get(currentMessage).isSkipped();
                        // check for null value for handlers since it's possible that exception is thrown
                        // when getting handlers for a given message
                        if (tracker.get(currentMessage).getHandlers() != null) {
                            KafkaConsumerRecord<String, String> finalCurrentMessage = currentMessage;
                            tracker.get(currentMessage).getHandlers().forEach(handler -> {
                                messageHandlers.putIfAbsent(handler, new ArrayList<>());
                                if (!isSkipped) {
                                    messageHandlers.get(handler).add(finalCurrentMessage);
                                    recordMessageIdTypeMap.putIfAbsent(finalCurrentMessage,
                                            tracker.get(finalCurrentMessage).getMessageProcessingIdTypePair());
                                }
                            });
                        }
                        consumerRecords.add(currentMessage);
                        if (currentMessage.equals(commitPointer)) {
                            tracker.remove(currentMessage);
                            commitPointer = null;
                            batchSizeCounter.decrementAndGet();
                            contextLogger.debug("MPF_BATCH: acquiring moveCommitPointer null tracker {},"
                                            + " batchSizeCounter : {}, commitPointer",
                                    tracker.size(), batchSizeCounter.get(), commitPointer);
                            break;
                        } else {
                            var prevMessage = currentMessage;
                            currentMessage = tracker.nextKey(currentMessage);
                            tracker.remove(prevMessage);
                            batchSizeCounter.decrementAndGet();
                            contextLogger.debug("MPF_BATCH: acquiring moveCommitPointer tracker {},"
                                            + " batchSizeCounter : {}, commitPointer",
                                    tracker.size(), batchSizeCounter.get(), commitPointer);
                        }
                        commitCounter++;
                    }
                } finally {
                    contextLogger.debug("moveCommitPointerLock end executePreCommitHookAndCommitRecords");
                    moveCommitPointerLock.unlock();
                    contextLogger.debug("MPF_BATCH: releasing moveCommitPointer lock by Thread {}",
                            Thread.currentThread().getName());
                }
                contextLogger.debug("MPF_BATCH: Number of message handlers: {}, records: {}",
                        messageHandlers.size(), consumerRecords.size());

            }
            return Triple.of(messageHandlers, recordMessageIdTypeMap, consumerRecords);
        }).flatMap(ret -> Observable.fromIterable(ret.getLeft().entrySet())
                .flatMapCompletable(handlerAndRecords -> {
                    contextLogger.debug("MPF_BATCH: About to call preCommitHook on handler: {}",
                            handlerAndRecords.getKey().getName());
                    var messageHandler = handlerAndRecords.getKey();
                    var messageIdTypePairs = handlerAndRecords.getValue()
                            .stream().map(record -> ret.getMiddle().get(record))
                            .collect(Collectors.toList());
                    if (messageHandler instanceof DnpBaseMessageProcessorV2) {
                        var handler = (DnpBaseMessageProcessorV2<?>) messageHandler;
                        return handler.buildTlContextForPreCommitHook(handler.getBuilderType(), contextReqs,
                                contextLogger)
                                .flatMapCompletable(context -> {
                                    if (context instanceof DnpContextRx) {
                                        contextLogger.debug("MPF_BATCH: About to call preCommitHook on messages: {}",
                                                messageIdTypePairs.toString());
                                        var dnpContextRx = (DnpContextRx) context;
                                        return wrapInMetricsCompletable(Completable.defer(() ->
                                                        handler.preCommitHook(dnpContextRx, messageIdTypePairs)),
                                                PRECOMMITHOOK_TIMER)
                                                .retryWhen(errors -> {
                                                    var backoff = ExponentialRetryRx.builder().withExponentialDelay(
                                                            getMessageBackoffMs(), 1.5)
                                                            .withFailOnExceptionCheck(S3Exception.class,
                                                                    MPFErrorHandlingUtil::isS3ThrottlingException)
                                                            .build();
                                                    return backoff.apply(errors);
                                                })
                                                .retryWhen(errors -> {
                                                    ExponentialRetryRx backoff = ExponentialRetryRx.builder()
                                                            .withExponentialDelay(getMessageBackoffMs(), 1.5)
                                                            .withMaximumRetryCount(getMessageRetries())
                                                            .withFailOnExceptionCheck(Throwable.class, throwable ->
                                                                    !isS3ThrottlingException(throwable))
                                                            .build();
                                                    return backoff.apply(errors);
                                                });

                                    }
                                    return Completable.complete();
                                }).retryWhen(errors -> {
                                    var backoff = ExponentialRetryRx.builder().withExponentialDelay(
                                            getMessageBackoffMs(), 1.5)
                                            .withFailOnExceptionCheck(S3Exception.class,
                                                    MPFErrorHandlingUtil::isS3ThrottlingException)
                                            .build();
                                    return backoff.apply(errors);
                                }).onErrorResumeNext(err -> {
                                    if (isS3ThrottlingException(err)) {
                                        contextLogger.warn("S3 rate-limiting exception encountered during preCommitHook"
                                                + ", will send batch of {} messages to SQS to backoff and retry",
                                                handlerAndRecords.getValue().size());
                                        kafkaConsumer.incrementS3ThrottlingExceptionCounter();
                                        return Completable.fromAction(() -> handlerAndRecords.getValue()
                                                .forEach(record -> record.getDelegate().record().headers()
                                                        .add(PRE_COMMIT_HOOK_S3_RATE_LIMIT_HEADER, TRUE
                                                                .toString().getBytes(StandardCharsets.UTF_8))));
                                    }
                                    return Completable.error(err);
                                });
                    }
                    return Completable.complete();
                }).doOnError(err -> {
                    contextLogger.error("MPF_BATCH: Completed preCommitHook execution with Error {}", err);
                    mpfMetricRegistry.getFailureCounter(EXECUTE_PRECOMMITHOOK_FAILURE_COUNTER,err).increment(1);
                })
                .onErrorResumeNext(err -> Completable.complete())
                .andThen(Single.just(ret.getRight()))
        ).flatMapCompletable(consumerRecords -> commitRecords(consumerRecords)
                                .observeOn(Schedulers.io())
                .doOnComplete(() -> contextLogger.debug("MPF_BATCH: Successfully processed and committed {} "
                        + "records on Thread {}, tracker size {}, batch size {}",
                        consumerRecords.size(),
                        Thread.currentThread().getName(),
                        tracker.size(),
                        batchSizeCounter.get()))
                .andThen(Single.defer(() -> Single.fromCallable(() -> {
                    pausePartitionsLock.acquire();
                    contextLogger.debug("MPF_BATCH: preCommitHook Value of isProcessing {}, isBackPressurePaused: {}",
                            kafkaConsumer.isProcessing(), isBackPressurePaused.get());
                    return isBackPressurePaused.get() && (batchSizeCounter.get() <= TRACKER_RESUME_SIZE
                            || tracker.size() == TRACKER_RESUME_SIZE);
                })).flatMapCompletable(isReadyToResumeConsumer -> {
                    if (isReadyToResumeConsumer) {
                        return Completable.fromAction(() -> isBackPressurePaused.set(false))
                                .andThen(Completable.defer(kafkaConsumer::setOffsetAndResumeConsumer))
                                .doOnComplete(() -> contextLogger.debug("MPF_BATCH:kafkaConsumer resumePartition. "
                                                + "isProcessing : {}, trackerSize : {}, batchSizeCounter {}, "
                                                + "isBackPressurePaused: {}", kafkaConsumer.isProcessing(),
                                        tracker.size(), batchSizeCounter.get(), isBackPressurePaused.get()));
                    }
                    return Completable.complete();
                }).doOnEvent(ign -> pausePartitionsLock.release())
                        .doOnDispose(pausePartitionsLock::release))
                )
                .andThen(Completable.defer(() -> {
                    if (batchSizeCounter.get() >= batchMaxSize) {
                        return Completable.fromAction(() ->
                                        contextLogger.debug("MPF_BATCH: Recursive call on Thread {}",
                                                Thread.currentThread().getName()))
                                // Switch IO thread and if lock not acquired, slow recursion down
                                .delay(isLockAcquired(lockGuid) ? 0 : 1, TimeUnit.SECONDS, Schedulers.io())
                                .andThen(Completable.defer(() -> wrapInMetricsCompletable(
                                        executePreCommitHookAndCommitRecords(lockGuid, isSizeBased),
                                        EXECUTE_PRECOMMITHOOK_TIMER)));
                    } else {
                        return Completable.complete();
                    }
                })
                ).doOnError(e -> {
                    contextLogger.error("Error while executePreCommitHookAndCommitRecords", e);
                    mpfMetricRegistry.getFailureCounter(EXECUTE_PRECOMMITHOOK_FAILURE_COUNTER,e).increment(1);
                })
                .doFinally(() -> {
                    boolean lockReleased = releaseLock(lockGuid);
                    contextLogger.debug("MPF_BATCH: releasing preCommitHook lock {} by Thread {}: {}",
                            lockGuid, Thread.currentThread().getName(), lockReleased);
                });
    }

    /**
     * Commit records to Kafka, delete them from SQS, or send to SQS based on their origin as indicated by headers.
     *
     * @param consumerRecords Records to delete, commit, or send to SQS for retry
     * @return Completable
     */
    private Completable commitRecords(List<KafkaConsumerRecord<String, String>> consumerRecords) {
        return Single.fromCallable(() -> consumerRecords.stream().collect(Collectors.partitioningBy(record ->
                        doesConsumerRecordContainHeader(record, RECEIPT_HANDLE_HEADER))))
                .flatMapCompletable(isSqsRecordMap -> commitSqsRecords(isSqsRecordMap.get(true))
                        .andThen(Completable.defer(() -> commitKafkaRecords(isSqsRecordMap.get(false)))));
    }

    /**
     * Update any records from SQS that failed with s3 throttling exception and delete the rest from SQS
     *
     * @param sqsRecords Records polled from SQS
     * @return Completable
     */
    private Completable commitSqsRecords(List<KafkaConsumerRecord<String, String>> sqsRecords) {
        if (CollectionUtils.isEmpty(sqsRecords)) {
            return Completable.complete();
        }
        return Single.fromCallable(() -> cleanFailureRecordMap(sqsRecords.stream()
                // S3 throttling errors during processing handled at poll level.
                        .filter(record -> !doesConsumerRecordContainHeader(record, S3_EXCEPTION_ENCOUNTERED_HEADER))
                        .collect(Collectors.partitioningBy(record ->
                                doesConsumerRecordContainHeader(record, PRE_COMMIT_HOOK_S3_RATE_LIMIT_HEADER)))))
                .flatMapCompletable(isFailureRecordMap -> tlMessagePipeline.getPipelineManager().getMpfSqsClient()
                        .changeMessageVisibilityBatch(isFailureRecordMap.get(true))
                        .doOnComplete(() -> logCommit("Updated %d records in SQS due to error in"
                                + " preCommitHook", isFailureRecordMap.get(true).size()))
                        .andThen(Completable.defer(() -> tlMessagePipeline.getPipelineManager()
                                .getMpfSqsClient().deleteSqsMessages(isFailureRecordMap.get(false))
                                .doOnComplete(() -> logCommit("Successfully processed and deleted %d records"
                                        + " from SQS", isFailureRecordMap.get(false).size())))));
    }

    /**
     * Clean up any duplicate SQS message ids in the batches to delete and update.
     * If an id is seen in both the update and delete lists, it will only be deleted.
     *
     * @param isFailureRecordMap Map from boolean indicating whether record failed with s3 throttling to list of records
     * @return Re-constructed version of the given map with distinct SQS message ids for all records in the map.
     */
    private Map<Boolean, List<KafkaConsumerRecord<String, String>>> cleanFailureRecordMap(
            Map<Boolean, List<KafkaConsumerRecord<String, String>>> isFailureRecordMap) {
        List<KafkaConsumerRecord<String, String>> recordsToDelete = isFailureRecordMap.get(false);
        List<KafkaConsumerRecord<String, String>> cleanedRecordsToDelete = new ArrayList<>();
        Map<String, Boolean> idsSeenMap = new ConcurrentHashMap<>();
        for (KafkaConsumerRecord<String, String> recordToDelete : recordsToDelete) {
            String id = new String(recordToDelete.getDelegate().record()
                    .headers().lastHeader(MESSAGE_ID_HEADER).value());
            if (idsSeenMap.getOrDefault(id, false)) {
                contextLogger.warn("Duplicate SQS message id {} detected for delete. This means that an SQS message"
                                + " was processed multiple times which can happen when the pipeline's configured "
                                + "maxMessageProcessingTimeInMins is shorter than the configured batchIntervalMillisec",
                        id);
            } else {
                cleanedRecordsToDelete.add(recordToDelete);
                idsSeenMap.put(id, true);
            }
        }
        List<KafkaConsumerRecord<String, String>> recordsToUpdate = isFailureRecordMap.get(true);
        List<KafkaConsumerRecord<String, String>> cleanedRecordsToUpdate = new ArrayList<>();
        for (KafkaConsumerRecord<String, String> recordToUpdate : recordsToUpdate) {
            String id = new String(recordToUpdate.getDelegate().record()
                    .headers().lastHeader(MESSAGE_ID_HEADER).value());
            if (idsSeenMap.getOrDefault(id, false)) {
                contextLogger.warn("Duplicate SQS message id {} detected for update. his means that an SQS message"
                                + " was processed multiple times which can happen when the pipeline's configured "
                                + "maxMessageProcessingTimeInMins is shorter than the configured batchIntervalMillisec",
                        id);
            } else {
                cleanedRecordsToUpdate.add(recordToUpdate);
                idsSeenMap.put(id, true);
            }
        }
        return Map.of(false, cleanedRecordsToDelete, true, cleanedRecordsToUpdate);
    }

    /**
     * Send any records from kafka that failed with s3 throttling exception to SQS and commit to kafka.
     *
     * @param kafkaRecords Records polled from Kafka.
     * @return Completable
     */
    private Completable commitKafkaRecords(List<KafkaConsumerRecord<String, String>> kafkaRecords) {
        if (CollectionUtils.isEmpty(kafkaRecords)) {
            return Completable.complete();
        }
        return Single.fromCallable(() -> kafkaRecords.stream().filter(record ->
                        doesConsumerRecordContainHeader(record, PRE_COMMIT_HOOK_S3_RATE_LIMIT_HEADER))
                        .collect(Collectors.toList()))
                .flatMapCompletable(failedRecords -> {
                    if (failedRecords.size() > 0) {
                        return tlMessagePipeline.getPipelineManager()
                            .handleSqsRateLimitError(failedRecords)
                            .doOnComplete(() -> contextLogger.info("Sent {} records to SQS for retry due "
                                    + "to error in preCommitHook", failedRecords.size()));
                    }
                    return Completable.complete();
                })
                .andThen(Completable.defer(() -> kafkaConsumer.consumerCommit(kafkaRecords)
                        .doOnComplete(() -> logCommit("Successfully processed and committed %d records"
                                + " to Kafka", kafkaRecords.size()))));
    }

    /**
     * Info log the given formatted message about committing to kafka/sqs if more than 0 records.
     *
     * @param formattedMessage Formatted message to log
     * @param numRecords       Number of records to log
     */
    private void logCommit(String formattedMessage, int numRecords) {
        if (numRecords > 0) {
            contextLogger.info(String.format(formattedMessage, numRecords));
        }
    }

    /**
     * Perform the following operations:
     * 1. Check number of handler counter and if it's zero, move the commit pointer here to mark eligibility of the
     * message for commit
     * 2. Recursively checking for the same for subsequent records.
     *
     * @param consumerRecord the consumer record
     */
    private void moveCommitPointer(KafkaConsumerRecord<String, String> consumerRecord) {
        MessageTracker messageTracker = tracker.get(consumerRecord);
        if (messageTracker != null && messageTracker.getPendingHandlerCounter() == 0
                && messageTracker.isReadyToCommit()) {
            commitPointer = consumerRecord;
            batchSizeCounter.incrementAndGet();
            contextLogger.debug("MPF_BATCH: Commit Pointer moved to {}, Batch size counter {}",
                    String.format("%s:%s:%d", consumerRecord.topic(), consumerRecord.partition(),
                            consumerRecord.offset()),
                    batchSizeCounter.get());
            if (tracker.nextKey(consumerRecord) != null) {
                moveCommitPointer(tracker.nextKey(consumerRecord));
            }
        }
    }

    protected KafkaConsumerRecord<String, String> getCommitPointer() {
        return commitPointer;
    }

    protected int getBatchSizeCounter() {
        return batchSizeCounter.get();
    }

    private boolean acquireLock(String lockGuid) {
        synchronized (this) {
            if (PRE_COMMIT_HOOK_LOCK.size() > 0) {
                return PRE_COMMIT_HOOK_LOCK.contains(lockGuid);
            } else {
                return PRE_COMMIT_HOOK_LOCK.add(lockGuid);
            }
        }
    }

    /**
     * Determine if the preCommitHook lock is currently acquired by the given lockGuid.
     *
     * @param lockGuid UUID that may have acquired the preCommitHook lock
     * @return True if lockGuid currently has acquired the preCommitHook lock. False, otherwise.
     */
    private boolean isLockAcquired(String lockGuid) {
        return PRE_COMMIT_HOOK_LOCK.contains(lockGuid);
    }

    private boolean releaseLock(String lockGuid) {
        return PRE_COMMIT_HOOK_LOCK.remove(lockGuid);
    }

    /**
     * Wrapper to wrap the result of the APIs in their respective metrics
     *
     * @param action action
     * @param metric metric
     * @return Completable
     */
    public Completable wrapInMetricsCompletable(Completable action, String metric) {
        return Single.fromCallable(Timer::start)
                .flatMapCompletable(sample ->
                        action.doOnEvent(ex -> {
                            recordCounterMetricData(metric, ex);
                            recordTimerMetricData(metric,sample, ex);
                        })).observeOn(Schedulers.io());
    }

    /**
     * method to record counter metrics data
     *
     * @param metricEnum metricEnum
     * @param ex         exception
     */
    protected void recordCounterMetricData(String metricEnum, Throwable ex) {
        mpfMetricRegistry.getCounter(metricEnum + ".counter").increment(1);
        // record success and failure metrics
        if (ex == null) {
            // success
            mpfMetricRegistry.getSuccessCounter(metricEnum + ".success.counter").increment(1);
        } else {
            // failure
            mpfMetricRegistry.getFailureCounter(metricEnum + ".failure.counter",ex).increment(1);
        }
    }

    /**
     * method to record timer metrics data
     *
     * @param metricEnum metricEnum
     * @param ex ex
     */
    protected void recordTimerMetricData(String metricEnum, Timer.Sample sample, Throwable ex) {
        long time = sample.stop(mpfMetricRegistry.getTimer(metricEnum));

        // record success and failure metrics
        if (ex == null) {
            // success
            mpfMetricRegistry.getSuccessTimer(metricEnum).record(time, TimeUnit.NANOSECONDS);
        } else {
            // failure
            mpfMetricRegistry.getFailureTimer(metricEnum, ex).record(time, TimeUnit.NANOSECONDS);
        }
    }

    public boolean isBackPressurePaused() {
        return isBackPressurePaused.get();
    }

    /**
     * Disable time-based batching. For use when no longer using this offsetTracker.
     */
    public void disableTimeBasedBatching() {
        this.isShutdown = true;
    }
}
