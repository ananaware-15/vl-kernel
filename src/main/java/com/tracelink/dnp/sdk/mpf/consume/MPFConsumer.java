/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFMessageController;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.repo.TLDecidersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlersRepo;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFExecutorUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.kafka.client.config.TLKafkaConsumerConfig;
import com.tracelink.kafka.client.config.TLKafkaProducerConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.AsyncResult;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.common.errors.InvalidPidMappingException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getTimeNow;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInCompletable;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.wrapMetricInSingle;

/**
 * The class for mpf consumer
 */
@SuppressWarnings("unchecked")
public class MPFConsumer {

    private final Vertx vertx;
    private ModuleContext moduleContext;
    private final ContextLogger contextLogger;
    private final MPFConsumerConfig config;
    private final PrefixLookupManagerVertex prefixLookupManager;
    private final TLMessageHandlerRegistry messageHandlerRegistry;
    private KafkaConsumer kafkaConsumer;
    private KafkaProducer kafkaProducer;
    private final MPFS3Client mpfs3Client;
    private final MPFS3Helper mpfs3Helper;
    private final CountDownLatch shutdownLatch = new CountDownLatch(1);
    private volatile boolean shuttingDown = false;
    private Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable;
    private final String errorMessageType;
    private final MPFContextReqsCarrier contextReqs;

    // Describes whether the consumer is paused due to health check or deployment. Does not include pause for processing
    private final AtomicBoolean isConsumerPaused = new AtomicBoolean(false);
    private final AtomicInteger isProcessing = new AtomicInteger(0);
    private long pollWhileConsumerIsPausedTimerId;

    private static final int MAX_PROCESSING_TIME_DEFAULT = 1;
    private static final int MS_PER_MIN = 60 * 1000;
    private ContextLogger messageLogger;

    private final Map<MPFMessageClass, Counter> successCounters = new HashMap<>();
    private final Map<MPFMessageClass, Counter> errorCounters = new HashMap<>();
    private final Map<MPFMessageClass, Counter> skipCounters = new HashMap<>();
    private final Timer kafkaMetricTimer;
    private final Timer kafkaOffsetMetricTimer;
    private final Timer messageProcessingTimer;
    private final DistributionSummary kafkaMetricRecordSize;
    private final DistributionSummary kafkaMetricThrottle;

    /**
     * Constructor for MPFConsumer
     *
     * @param vertx                  vertx
     * @param moduleContext          module context
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @param contextLogger          context logger
     * @param config                 MPFConsumerConfig
     * @param contextReqs            Required objects to create a context
     * @param mpfs3Client            The shared MPF S3client
     */
    public MPFConsumer(Vertx vertx, ModuleContext moduleContext, TLMessageHandlerRegistry messageHandlerRegistry,
                       ContextLogger contextLogger, MPFConsumerConfig config,
                       MPFContextReqsCarrier contextReqs, MPFS3Client mpfs3Client) {
        this.vertx = vertx;
        this.moduleContext = moduleContext;
        this.messageHandlerRegistry = messageHandlerRegistry;
        this.contextLogger = MessageUtils.createContextLogger(moduleContext, this.getClass().getName());
        this.config = config;
        this.prefixLookupManager = contextReqs.getPrefixLookupManager();
        this.mpfs3Helper = new MPFS3HelperImpl(contextLogger, moduleContext, vertx);
        this.errorMessageType = MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName());
        this.contextReqs = contextReqs;
        this.mpfs3Client = mpfs3Client;
        buildConsumerMetrics();

        //Metrics
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        kafkaMetricTimer = metricRegistry.timer(MPFConsumer.class, "kafka.request.latency");
        kafkaOffsetMetricTimer = metricRegistry.timer(MPFConsumer.class, "kafka.offset.request.latency");
        messageProcessingTimer = metricRegistry.timer(MPFConsumer.class, "message.process.latency");
        kafkaMetricRecordSize = metricRegistry.summary(MPFConsumer.class, "kafka.request.size.bytes");
        kafkaMetricThrottle = metricRegistry.summary(MPFConsumer.class, "kafka.throttle.time");
    }

    private void buildConsumerMetrics() {
        DefaultMetricRegistry registry = DefaultMetricRegistry.instance(moduleContext);
        for (MPFMessageClass messageClass : MPFMessageClass.values()) {
            successCounters.put(messageClass, registry.counter(this.getClass(), "message.success",
                    Pair.of("message.class", messageClass.name())));
            errorCounters.put(messageClass, registry.counter(this.getClass(), "message.error",
                    Pair.of("message.class", messageClass.name())));
            skipCounters.put(messageClass, registry.counter(this.getClass(), "message.skip",
                    Pair.of("message.class", messageClass.name())));
        }
    }

    /**
     * The method to initialize the MPFConsumer
     *
     * @return Completable
     */
    public Completable init() {
        return MPFConfigRetrieverRegistry.getInstance()
                .getTlMpfConfigRetriever()
                .getKafkaBootstrapServerAddress()
                .doOnError(err -> contextLogger.error("Fail to get bootstrap address", err))
                .flatMapCompletable(bootstrapServerAddress ->
                        createKafkaConsumer(bootstrapServerAddress)
                                .andThen(createKafkaProducer(bootstrapServerAddress))
                );
    }

    private Completable createKafkaConsumer(String bootstrapServerAddress) {

        return Single.fromCallable(() -> {
            TLKafkaConsumerConfig kafkaConsumerConfig = TLKafkaConsumerConfig.builder()
                    .withBootstrapServers(bootstrapServerAddress)
                    .withEnableAutoCommit(false)
                    .withGroupId(config.getConsumerGroupName())
                    .withIsLocal(PropertiesUtils.isLocal())
                    .withIsolationLevel(TLKafkaConsumerConfig.TLKafkaConsumerIsolationLevel.READ_COMMITTED)
                    //TODO Enable this once field is added in TLKafkaConsumerConfig
                    //.withConsumerMaxPollRecords(config.getConsumerMaxPollRecords())
                    .withMaxPollIntervalMs(
                            (config.maxMessageProcessingTimeInMins > 0
                                    ? config.maxMessageProcessingTimeInMins
                                    : MAX_PROCESSING_TIME_DEFAULT)
                                    * MS_PER_MIN)
                    .build();

            Map<String, String> consumerConfigs = kafkaConsumerConfig.toMap();

            //TODO Replace this with a field in TLKafkaConsumerConfig
            consumerConfigs.put("max.poll.records", String.valueOf(config.getConsumerMaxPollRecords()));

            kafkaConsumer = KafkaConsumer.create(vertx, consumerConfigs);
            if (isConsumerPaused.get()) {
                kafkaConsumer.pause();
                contextLogger.debug("Kafka consumer paused on init for either a health check or deployment.");
            }

            pollWhileConsumerIsPausedTimerId = vertx.setPeriodic(kafkaConsumerConfig.getMaxPollIntervalMs() / 2,
                    (id) -> {
                        if (isConsumerPaused.get() && !isProcessing()) {
                            kafkaConsumer.poll(Duration.ZERO);
                            contextLogger.debug(
                                    () -> "Polling while paused to prevent consumer poll timeout expiration");
                        }
                    });

            return kafkaConsumer;
        }).flatMapCompletable(consumer ->
                consumer.rxSubscribe(config.getTopicsToPoll())
                        .andThen(Completable.defer(() -> {
                            consumerRecordObservable = kafkaConsumer.toObservable();
                            return Completable.complete();
                        }))
                        .doOnComplete(() -> contextLogger.info("Successfully Subscribe topics: {}",
                                config.getTopicsToPoll()))
                        .doOnError(err -> contextLogger.error("Fail to create kafka consumer", err)));
    }

    private Completable createKafkaProducer(String bootstrapServerAddress) {
        return Single.fromCallable(() -> {

            TLKafkaProducerConfig.TLKafkaProducerConfigBuilder builder = TLKafkaProducerConfig.builder()
                    .withBootstrapServers(bootstrapServerAddress)
                    .withRetries(3)
                    .withIsLocal(PropertiesUtils.isLocal());

            TLKafkaProducerConfig kafkaProducerConfig = builder.build();

            Map<String, String> producerConfigs = kafkaProducerConfig.toMap();
            kafkaProducer = KafkaProducer.create(vertx, producerConfigs);
            return kafkaProducer;
        }).ignoreElement()
                .doOnComplete(() -> contextLogger.info("Successfully initialized kafka producer."))
                .doOnError(err -> contextLogger.error("Fail to create kafka producer", err));
    }

    /**
     * The method to start poll.
     * <p>
     * If the app is running locally or the app has finished starting up, start the polling immediately.
     * Otherwise, they will be started when the app is resumed after deployment is complete.
     *
     * @param isAppStarted True if the app is finished starting up, otherwise false.
     * @return Completable
     */
    public Completable startPoll(boolean isAppStarted) {
        return isAppStarted || PropertiesUtils.isLocal()
                ? init()
                .doOnComplete(() ->
                        poll().subscribe(
                                () -> {
                                    if (shuttingDown) {
                                        stop();
                                    }
                                }
                        )
                )
                .doOnError(err -> contextLogger.error("Fail to init consumer", err))
                .doOnComplete(() -> contextLogger.info("Successfully init MPFConsumer"))
                : Completable.complete();
    }

    /**
     * The method to stop poll
     *
     * @return Completable
     */
    public Completable stopPoll() {
        return Completable.fromRunnable(() -> {
            vertx.cancelTimer(pollWhileConsumerIsPausedTimerId);
            shuttingDown = true;
            if (isProcessing()) {
                stop();
            }
            Try.run(shutdownLatch::await);
        });
    }

    private Disposable stop() {
        return kafkaConsumer.rxUnsubscribe()
                .doOnComplete(() -> contextLogger.info("Consumer unsubscribe successfully"))
                .doOnError(err -> contextLogger.info("Consumer failed to unsubscribe", err))
                .andThen(Completable.defer(() -> kafkaConsumer.rxClose())
                        .doOnComplete(() -> contextLogger.info("Consumer closed successfully"))
                        .doOnError(err -> contextLogger.info("Consumer failed to close", err)))
                .doFinally(shutdownLatch::countDown)
                .subscribe();
    }

    /*private Completable unsubscribeAndCloseConsumer() {
        return kafkaConsumer.rxUnsubscribe()
                .doOnComplete(() -> contextLogger.info("Consumer unsubscribe successfully"))
                .doOnError(err -> contextLogger.info("Consumer failed to unsubscribe", err))
                .andThen(Completable.defer(() -> kafkaConsumer.rxClose())
                        .doOnComplete(() -> contextLogger.info("Consumer closed successfully"))
                        .doOnError(err -> contextLogger.info("Consumer failed to close", err)))
                .doFinally(shutdownLatch::countDown);
    }*/

    /**
     * Checks whether polling is shutting down for this MPFConsumer.
     *
     * @return true if shutting down, false otherwise.
     */
    public boolean isShuttingDown() {
        return shuttingDown;
    }

    /**
     * This method polls for kafka records, buffers based on the size or time, and processes the
     * kafka messages simultaneously.
     *
     * @return a completable
     */
    private Completable poll() {
        return consumerRecordObservable
                .buffer(config.getConsumerPollIntervalMs(),
                        TimeUnit.MILLISECONDS, Schedulers.io(),
                        config.getConsumerMaxPollRecords())
                .filter(this::shouldProcessRecords)
                .doOnNext(records -> pausePartitions())
                .concatMapCompletable(records -> Observable.fromIterable(records)
                        .flatMapSingle(record ->
                                wrapMetricInCompletable(processConsumerRecord(record), messageProcessingTimer)
                                        .subscribeOn(MPFExecutorUtils.getConsumerThreadPool())
                                        .toSingle(() -> record))
                        // TODO: TLNK-48569 Optimize to process by topic-partition
                        .toList()
                        .flatMapCompletable(this::consumerCommit)
                        .doOnEvent(throwable -> {
                            resumePartition();
                            contextLogger.info("Completed processing {}", records.size());
                        }))
                .onErrorResumeNext(th -> {
                    contextLogger.warn("Error encountered while consuming messages", th);
                    return Completable.complete();
                });
    }

    /**
     * The partitions for which the records polled are paused. The processing flag is set to true
     *
     */
    private void pausePartitions() {
        if (isConsumerPaused.get()) {
            contextLogger.warn("Message processing should be paused");
        }
        isProcessing.incrementAndGet();
        contextLogger.debug(() -> "Pausing consumption");
        kafkaConsumer.pause();
    }

    /**
     * The partitions that were paused as part of the batch processing are resumed here.
     *
     */
    private void resumePartition() {
        if (isProcessing.get() < 1) {
            contextLogger.warn("Processing is not started to resume");
        }
        isProcessing.decrementAndGet();
        if (!shuttingDown && !isConsumerPaused.get()) {
            contextLogger.debug(() -> "Resuming consumption");
            kafkaConsumer.resume();
        }
    }

    /**
     * Filter if the records should continue processing either if the records are available
     * or if the consumers are not paused
     *
     * @param records the kafka records
     * @return a boolean
     */
    private boolean shouldProcessRecords(List<KafkaConsumerRecord<String, String>> records) {
        if (records == null || records.isEmpty()) {
            contextLogger.trace("Records are empty. Skipping to poll next records");
            return false;
        } else if (isConsumerPaused.get()) {
            contextLogger.warn("Messages were polled before the consumer was paused because of "
                    + "HEALTH-CHECK/DEPLOYMENT. This might cause the polled messages to fail");
            return false;
        }
        return true;
    }

    /**
     * Commits the records processed from the list of KafkaConsumerRecord.
     * The commit is asynchronous hence the subscribe method is called instead of waiting for the
     * commit to complete.
     *
     * @param records list of KafkaConsumerRecords
     * @return a Completable
     */
    private Completable consumerCommit(List<KafkaConsumerRecord<String, String>> records) {
        return Completable.defer(() -> wrapMetricInCompletable(ScheduledRxUtils.completableFromFuture(
                                kafkaConsumer.getDelegate().commit(sortedOffsetMap(records)).toCompletionStage()),
                        kafkaOffsetMetricTimer)
                        .doOnComplete(() -> contextLogger.debug(() -> "Committed offsets: " + records))
                        .onErrorResumeNext(this::handleOffsetCommitError))
                .onErrorResumeNext(this::handleOffsetCommitError);
    }

    /**
     * Recreates the kafka consumer when the call to commit offset fails
     *
     * @param throwable the throwable
     * @return Completable of complete
     */
    private Completable handleOffsetCommitError(Throwable throwable) {
        contextLogger.error("Failed to commit offset. Reason: ", throwable);
        return kafkaConsumer.rxUnsubscribe()
                .doOnComplete(() -> contextLogger.info("Consumer unsubscribe successfully"))
                .doOnError(err -> contextLogger.info("Consumer failed to unsubscribe", err))
                .doFinally(shutdownLatch::countDown)
                .andThen(Completable.defer(() -> startPoll(true)));
    }

    /**
     * This method takes a list of records of KafkaConsumerRecord and returns a
     * map of TopicPartition and OffsetAndMetadata that has the largest value of offset
     * for a given topic-partition. This is to avoid multiple offset commits for the same partitions
     * in a single call and also to prevent older offset to commit last (which caused messages
     * to be replayed).
     *
     * @param records list of KafkaConsumerRecord
     * @return a map of TopicPartition and OffsetAndMetadata
     */
    private Map<TopicPartition, OffsetAndMetadata> sortedOffsetMap(List<KafkaConsumerRecord<String, String>> records) {
        return records.stream()
                .collect(Collectors.groupingBy(record -> record.topic() + "~" + record.partition(),
                        Collectors.maxBy(Comparator.comparingLong(KafkaConsumerRecord::offset))))
                .values().stream()
                .filter(Optional::isPresent)
                .map(Optional::get)
                .collect(Collectors.toMap(record -> new TopicPartition(record.topic(), record.partition()),
                        record -> new OffsetAndMetadata().setOffset(record.offset() + 1)));
    }

    /**
     * Pauses message consumption until resumed with resumeMessageConsumption.
     *
     * @return Completable
     */
    public Completable pauseMessageConsumption() {
        return Completable.fromAction(() -> {
            if (kafkaConsumer != null && !isConsumerPaused.getAndSet(true)) {
                kafkaConsumer.pause();
                contextLogger.info("Kafka consumer paused for either a health check or deployment.");
            }
        });
    }

    private boolean isProcessing() {
        return isProcessing.get() > 0;
    }

    /**
     * Allows message consumption to resume.
     * <p>
     * If the Kafka consumer has not been created yet, creates it and the producer.
     * This is to avoid processing messages before the app's modules are finished starting up.
     * <p>
     * If the consumer does exist, manually finds the offset of the last committed message and seeks back to it.
     * This prevents skipped messages after resuming. Also this method is called only when all the consumers
     * are paused.
     *
     * @return Completable
     */
    // TODO: TLNK-48762 don't resume consumers that were paused as part of message processing
    public Completable resumeMessageConsumption() {
        if (kafkaConsumer == null) {
            return startPoll(true);
        }
        return Completable.fromAction(() -> {
            if (isConsumerPaused.getAndSet(false)) {
                try {
                    setKafkaOffsetsAndResume();
                } catch (Exception exception) {
                    contextLogger.warn("Exception caught when trying to set Kafka offset. Will now resume message "
                            + "consumption without seeking to the last committed offset. Messages sent while message "
                            + "consumption was paused might not be consumed after resuming message consumption",
                            exception);
                    resumeKafkaConsumer();
                }
            }
        });
    }
    
    /**
     * Checks if message consumption for any partitions of this consumer is paused when a message is not being processed
     *
     * @return True if any of this consumer's topic partitions are paused and there is no message being processed.
     */
    public Single<Boolean> isMessageConsumptionPaused() {
        if (kafkaConsumer == null) {
            return Single.just(false);
        }
        return kafkaConsumer.rxPaused().flatMap(pausedPartitionSet -> Single.just(!isProcessing()
                && !((Set<TopicPartition>) pausedPartitionSet).isEmpty()));
    }

    /**
     * Set the Kafka offsets and resume consuming messages at those offsets.
     * <p>
     * If the Kafka offsets cannot be set to the last committed offset for each partition, message consumption
     * for this consumer will still resume.
     */
    private void setKafkaOffsetsAndResume() {
        // Retrieve the partitions assigned to this kafka consumer.
        kafkaConsumer.assignment((response) -> {
            AsyncResult<Set<io.vertx.kafka.client.common.TopicPartition>> asyncResultPartitions =
                    (AsyncResult<Set<io.vertx.kafka.client.common.TopicPartition>>) response;
            if (asyncResultPartitions.succeeded() && Objects.nonNull(asyncResultPartitions.result())) {
                Set<io.vertx.kafka.client.common.TopicPartition> partitions = asyncResultPartitions.result();
                AtomicInteger numPartitionsLeftToSeek = new AtomicInteger(partitions.size());
                // For each partition seek to its last committed offset.
                partitions.forEach(partition -> seekToCommittedOffsetAndResume(partition, numPartitionsLeftToSeek));
                if (partitions.isEmpty()) {
                    resumeKafkaConsumer();
                }
            } else {
                if (asyncResultPartitions.failed() && Objects.nonNull(asyncResultPartitions.cause())) {
                    contextLogger.warn("Failed to retrieve partitions assigned to this consumer. Will now resume "
                            + "message consumption without seeking to the last committed offset. Messages sent while "
                            + "message consumption was paused might not be consumed after resuming message consumption",
                            asyncResultPartitions.cause());
                }
                resumeKafkaConsumer();
            }
        });
    }

    /**
     * Set the Kafka offset for a given partition to its last committed offset and resume message consumption.
     * <p>
     * Message consumption will only resume once there are no more partitions left to try processing by seeking back to
     * their respective last committed offset. This is to prevent any messages from being skipped if the consumer is
     * resumed before some of its partitions are set to the correct offsets so that all messages on the partition
     * are consumed. If the committed offset is unavailable for a given partition, then the kafka offset will be set to
     * the beginning of that partition instead of the committed offset os that no messages are skipped.
     *
     * @param partition The TopicPartition to set the Kafka offset for.
     * @param numPartitionsLeftToSeek Number of partitions that need to try seeking to their respective offsets before
     *                                resuming message consumption for the Kafka consumer.
     */
    private void seekToCommittedOffsetAndResume(io.vertx.kafka.client.common.TopicPartition partition,
                                                AtomicInteger numPartitionsLeftToSeek) {
        try {
            kafkaConsumer.committed(partition, (responseOffset) -> {
                AsyncResult<io.vertx.kafka.client.consumer.OffsetAndMetadata> asyncResultOffset =
                        (AsyncResult<io.vertx.kafka.client.consumer.OffsetAndMetadata>) responseOffset;
                if (asyncResultOffset.succeeded() && Objects.nonNull(asyncResultOffset.result())) {
                    // Seek back to the last committed offset and resume the kafka consumer after all seeks are tried.
                    seekToOffsetAndResume(partition, asyncResultOffset.result().getOffset(), numPartitionsLeftToSeek);
                } else {
                    /* If the committed offset could not be retrieved for any reason, try seeking to the beginning of
                     * the partition instead of the committed offset before resuming. */
                    if (asyncResultOffset.failed() && Objects.nonNull(asyncResultOffset.cause())) {
                        contextLogger.warn("Failed to get the committed offset for partition " + partition + ". "
                                + "Will try seeking to the partition's beginning instead of its last committed offset.",
                                asyncResultOffset.cause());
                    }
                    seekToBeginningAndResume(partition, numPartitionsLeftToSeek);
                }
            });
        } catch (Exception exception) {
            contextLogger.warn("Caught exception when trying to get the committed offset for partition " + partition
                    + ". Will try seeking to this partition's beginning instead of its last committed offset.",
                    exception);
            seekToBeginningAndResume(partition, numPartitionsLeftToSeek);
        }
    }

    /**
     * Set the Kafka offset for a given partition to the given offset and resume message consumption.
     * <p>
     * Message consumption will only resume once there are no more partitions left to try seeking to an offset for.
     * This is to prevent any messages from being skipped if the consumer is resumed before some of its partitions are
     * set to the correct offsets.
     *
     * @param partition The TopicPartition to set the Kafka offset for.
     * @param offset The offset for the partition to seek to.
     * @param numPartitionsLeftToSeek Number of partitions that need to try seeking to their respective offsets before
     *                                resuming message consumption for the Kafka consumer.
     */
    private void seekToOffsetAndResume(io.vertx.kafka.client.common.TopicPartition partition, long offset,
                                       AtomicInteger numPartitionsLeftToSeek) {
        try {
            kafkaConsumer.seek(partition, offset, (voidAsyncResponse) -> {
                if (numPartitionsLeftToSeek.decrementAndGet() <= 0) {
                    resumeKafkaConsumer();
                }
                AsyncResult<Void> voidAsyncResult = (AsyncResult<Void>) voidAsyncResponse;
                if (voidAsyncResult.failed() && Objects.nonNull(voidAsyncResult.cause())) {
                    contextLogger.warn("Failed to seek to offset " + offset + " for partition " + partition
                            + ". Messages sent while message consumption was paused might not be consumed after "
                            + "resuming message consumption.", voidAsyncResult.cause());
                }
            });
        } catch (Exception exception) {
            contextLogger.warn("Caught exception when trying to seek to offset " + offset + " for partition "
                    + partition + ". Messages sent while message consumption was paused might not be consumed after "
                    + "resuming message consumption.", exception);
            if (numPartitionsLeftToSeek.decrementAndGet() <= 0) {
                resumeKafkaConsumer();
            }
        }
    }

    /**
     * Set the Kafka offset to the beginning offset of a given partition and resume message consumption.
     * <p>
     * Message consumption will only resume once there are no more partitions left to try seeking to an offset for.
     * This is to prevent any messages from being skipped if the consumer is resumed before some of its partitions are
     * set to the correct offsets. Seeking to the beginning of the partition will cause all messages in the partition's
     * logs to be consumed even if they have already been processed.
     *
     * @param partition The TopicPartition to set the Kafka offset for.
     * @param numPartitionsLeftToSeek Number of partitions that need to try seeking to their respective offsets before
     *                                resuming message consumption for the Kafka consumer.
     */
    private void seekToBeginningAndResume(io.vertx.kafka.client.common.TopicPartition partition,
                                          AtomicInteger numPartitionsLeftToSeek) {
        try {
            kafkaConsumer.seekToBeginning(partition, (voidAsyncResponse) -> {
                if (numPartitionsLeftToSeek.decrementAndGet() <= 0) {
                    resumeKafkaConsumer();
                }
                AsyncResult<Void> voidAsyncResult = (AsyncResult<Void>) voidAsyncResponse;
                if (voidAsyncResult.failed() && Objects.nonNull(voidAsyncResult.cause())) {
                    contextLogger.warn(() -> "Failed to seek to beginning for partition " + partition
                            + ". Messages sent while message consumption was paused might not be consumed after "
                            + "resuming message consumption.", voidAsyncResult.cause());
                }
            });
        } catch (Exception exception) {
            contextLogger.warn(() -> "Caught exception when trying to seek to beginning for partition "
                    + partition + ". Messages sent while message consumption was paused might not be consumed after "
                    + "resuming message consumption.", exception);
            if (numPartitionsLeftToSeek.decrementAndGet() <= 0) {
                resumeKafkaConsumer();
            }
        }
    }

    private void resumeKafkaConsumer() {
        kafkaConsumer.resume();
        contextLogger.info("Kafka consumer resumed.");
    }

    private MessageWrapper decodeInputKafkaMessage(String recordValue) {
        contextLogger.debug(() -> "Kafka message is " + MessageUtils.censorAuthZToken(recordValue));
        MessageWrapper messageWrapper = new MessageWrapper();

        return Json.decodeValue(recordValue, MPFKafkaMessageInternal.class)
                .map(messageWrapper::withInputKafkaMessage)
                .getOrElseGet(err -> messageWrapper.withThrowable(MPFErrorHandlingUtil
                        .createMPFInternalServerError("Fail to decode MPFKafkaMessageInternal", err)));
    }

    private Single<MessageWrapper> retrievePayloadS3(MessageWrapper messageWrapper) {
        messageLogger.info("retrieving message from s3 with object id: "
                + messageWrapper.inputKafkaMessage.getS3ObjectId());

        Timer.Sample sample = Timer.start();
        return mpfs3Helper.getMPFMessageFromS3(messageWrapper.inputKafkaMessage, mpfs3Client, sample)
                .map(messageWrapper::withInputMessageInternal)
                .onErrorResumeNext(err -> Single.just(messageWrapper.withThrowable(MPFErrorHandlingUtil
                        .createMPFInternalServerError("Fail to retrieve/decode MPFKafkaMessageInternal", err))));
    }

    private Single<MessageWrapper> retrievePayloadFromKafka(MessageWrapper messageWrapper) {
        var inputKafkaMessage = messageWrapper.inputKafkaMessage;
        messageLogger.info("retrieving message from kafka message itself with object id: "
                + messageWrapper.inputKafkaMessage.getS3ObjectId());
        var messageInternal = new MessageInternal();
        messageInternal.setMpfHeaderInternal(inputKafkaMessage.getMpfHeaderInternal());
        messageInternal.setDnpMessageHeaderInternal(inputKafkaMessage.getDnpMessageHeaderInternal());
        messageInternal.setPayload(inputKafkaMessage.getPayload());
        messageInternal.setMpfContextInternal(inputKafkaMessage.getMpfContextInternal());
        return Single.just(messageWrapper.withInputMessageInternal(messageInternal))
                .onErrorResumeNext(err -> Single.just(messageWrapper.withThrowable(MPFErrorHandlingUtil
                        .createMPFInternalServerError("Fail to retrieve/decode MPFKafkaMessageInternal", err))));
    }

    private Single<MessageWrapper> retrievePayload(MessageWrapper messageWrapper) {
        messageLogger = Utils.createStartUpLogger(this.getClass(),
                messageWrapper.inputKafkaMessage.getDnpMessageHeaderInternal().getLicensePlate(), moduleContext);
        if (messageWrapper.inputKafkaMessage.getPayload() != null
                && messageWrapper.inputKafkaMessage.getMpfContextInternal() != null) {
            return retrievePayloadFromKafka(messageWrapper);
        } else {
            return retrievePayloadS3(messageWrapper);
        }
    }

    private Completable processConsumerRecord(KafkaConsumerRecord<String, String> consumerRecord) {

        return Try.ofNullable(consumerRecord.value())
                .map(this::decodeInputKafkaMessage)
                .toSingle()
                .map(message -> {
                    kafkaMetricThrottle
                            .record(MessageUtils.getTimeNow() - message.inputKafkaMessage.getMpfHeaderInternal()
                                    .getPublishTime());
                    return message;
                })
                .observeOn(Schedulers.io())
                .flatMap(this::retrievePayload)
                .map(this::checkIfNeedToBeSkipped)
                .flatMapCompletable(messageWrapper -> {
                    MessageInternal mpfMessageInternal = messageWrapper.inputMessageInternal;
                    if (mpfMessageInternal.getMpfHeaderInternal().getNeedSkip()) {
                        // skip the record
                        Optional.ofNullable(skipCounters.get(messageWrapper.inputMessageInternal
                                .getMpfHeaderInternal().getMessageClass())).ifPresent(Counter::increment);
                        messageLogger.debug(() -> "Message being skipped with object id: {}"
                                + messageWrapper.inputKafkaMessage.getS3ObjectId());

                        return Completable.complete().doOnComplete(() ->
                                messageLogger.info("Skipping message. Successfully committed message to kafka with "
                                        + "s3 object id: {}", messageWrapper.inputKafkaMessage.getS3ObjectId()));
                    } else {
                        mpfMessageInternal.getMpfHeaderInternal().setConsumedTime(getTimeNow());
                        return processRecord(messageWrapper)
                                .doOnComplete(() -> messageLogger.info("Successfully processed and committed message"
                                                + " to kafka with s3 object id: {}",
                                        messageWrapper.inputKafkaMessage.getS3ObjectId()));
                    }
                })
                .onErrorResumeNext(err -> {
                    messageLogger.error("Failed to process message. Something went wrong, "
                            + "committing the message with exception", err);
                    // TODO For notification handlers, only retry those failed ones
                    return Completable.complete();
                });
    }

    private MessageWrapper checkIfNeedToBeSkipped(MessageWrapper messageWrapper) {
        String messageService = messageWrapper.inputMessageInternal
                .getMpfHeaderInternal().getDestinationMessageService();

        // If destination message service doesn't exist, skip the message.
        if (!StringUtils.isEmpty(messageService)
                && !messageHandlerRegistry.getDeciderHandlers().doesMessageServiceExist(messageService)
                && !messageHandlerRegistry.getActivityHandlers().doesMessageServiceExist(messageService)) {
            messageLogger.info("No message service found for request/response with service name: " + messageService);
            messageLogger.debug(() -> "Available decider message services: " + messageHandlerRegistry
                    .getDeciderHandlers().getAllMessageServices().stream()
                    .map(Object::toString).collect(Collectors.joining(", ")));
            messageLogger.debug(() -> "Available activity message services: " + messageHandlerRegistry
                    .getActivityHandlers().getAllMessageServices().stream()
                    .map(Object::toString).collect(Collectors.joining(", ")));
            messageWrapper.inputMessageInternal.getMpfHeaderInternal().setNeedSkip(true);
        }
        MPFMessageClass messageClass = messageWrapper.inputMessageInternal
                .getMpfHeaderInternal().getMessageClass();
        if (MPFMessageClass.FACT.equals(messageClass) && StringUtils.isEmpty(messageService)) {
            Set<String> messageServices = messageHandlerRegistry.getNotificationHandlers()
                    .getNotificationMessageServicesForMessageType(messageWrapper.inputMessageInternal
                            .getMpfHeaderInternal().getInputMessageType());
            if (messageServices.isEmpty()) {
                messageLogger.info(() -> "Fact has no message service defined for messageType: "
                        + messageWrapper.inputMessageInternal.getMpfHeaderInternal().getInputMessageType());
                messageWrapper.inputMessageInternal.getMpfHeaderInternal().setNeedSkip(true);
                messageLogger.debug(() -> "Available fact message services: " + messageHandlerRegistry
                        .getNotificationHandlers().getAllMessageServices().stream()
                        .map(Object::toString).collect(Collectors.joining(", ")));
            }
        }
        return messageWrapper;
    }

    private Completable processRecord(MessageWrapper messageWrapper) {
        // Clone the input message for processing,
        // if any error happens later, the original inputMessageInternal will be put to
        // the configured dead letter queue
        return Single.fromCallable(() -> messageWrapper.inputMessageInternal.clone())
                .flatMap(this::buildMPFMessageControllers)
                .flatMapObservable(Observable::fromIterable)
                .flatMapSingle(MPFMessageController::processMessage)
                .map(result -> {
                    Optional.ofNullable(successCounters.get(messageWrapper.inputMessageInternal
                            .getMpfHeaderInternal().getMessageClass())).ifPresent(Counter::increment);
                    return result;
                })
                .onErrorResumeNext(err -> {
                    Optional.ofNullable(errorCounters.get(messageWrapper.inputMessageInternal
                            .getMpfHeaderInternal().getMessageClass())).ifPresent(Counter::increment);

                    // If exception happened, mark the message with error message type
                    messageLogger.error("Marking message failed", err);
                    MessageInternal errMessageInternal = messageWrapper.inputMessageInternal;
                    errMessageInternal.getMpfHeaderInternal().setInputMessageType(errorMessageType);

                    return Observable.just(List.of(errMessageInternal));
                })
                .flatMapSingle(this::uploadTos3)
                .flatMapCompletable(this::handleKafkaCommit);
    }

    /**
     * Uploads the list of messages to their appropriate s3 buckets.
     *
     * @param messageInternals the list of messages to upload.
     * @return a list of kafka messages that have references to the stored messages.
     */
    private Single<List<MPFKafkaMessageInternal>> uploadTos3(List<MessageInternal> messageInternals) {
        return Observable.fromIterable(messageInternals)
                .flatMapSingle(messageInternal -> {
                    if (!isErrorMessageType(messageInternal.getMpfHeaderInternal().getInputMessageType())) {
                        Timer.Sample sample = Timer.start();
                        return mpfs3Helper.saveMPFMessageToS3(messageInternal, sample, mpfs3Client);
                    } else {
                        return Single.fromCallable(() ->
                                MessageUtils.createMpfKafkaMessageFromMessageInternal(messageInternal,
                                        contextLogger, moduleContext));
                    }
                })
                .toList();
    }

    /**
     * Handles the outgoing kafka message if the list of messages is not empty.
     *
     * @param outputMessages the list of outgoing kafka messages.
     * @return Completable.
     */
    private Completable handleKafkaCommit(List<MPFKafkaMessageInternal> outputMessages) {
        if (outputMessages.isEmpty()) {
            messageLogger.debug("outputMessages is empty.");
            return Completable.complete();
        } else {
            String messageType = outputMessages.get(0).getMpfHeaderInternal().getInputMessageType();
            if (isErrorMessageType(messageType) && StringUtils.isEmpty(config.getDeadletterQueueTopicName())) {
                messageLogger.warn("No dead letter has been configured, the message will be just committed");
                return Completable.complete();
            }
        }

        return Observable.fromIterable(outputMessages)
                .flatMapSingle(this::getKafkaProducerRecord)
                .flatMapSingle(producerRecord -> {
                    kafkaMetricRecordSize
                            .record(producerRecord.value().toString().getBytes(StandardCharsets.UTF_8).length);
                    return wrapMetricInSingle(kafkaProducer.rxSend(producerRecord), kafkaMetricTimer);
                }).toList()
                .flatMapCompletable(records -> Completable.complete())
                .retryWhen(this::recreateProducerOnInvalidPidMappingException);
    }

    /**
     * Creates a KafkaProducer record for a message internal. If the inputMessageType is of
     * error type then the appropriate KafkaProducer record is created.
     *
     * @param mpfKafkaMessageInternal the mpfKafkaMessageInternal
     * @return a Single of KafkaProducerRecord
     */
    private Single<KafkaProducerRecord> getKafkaProducerRecord(MPFKafkaMessageInternal mpfKafkaMessageInternal) {
        String inputMessageType = mpfKafkaMessageInternal.getMpfHeaderInternal().getInputMessageType();
        String deadLetterQueueName = config.getDeadletterQueueTopicName();
        if (isErrorMessageType(inputMessageType)) {
            messageLogger.info("Moving failed message to dead letter queue : {}", deadLetterQueueName);
            return MessageUtils.getKafkaProducerRecordForError(mpfKafkaMessageInternal, deadLetterQueueName);
        } else {
            return MessageUtils.getKafkaProducerRecord(mpfKafkaMessageInternal);
        }
    }

    /**
     * Recreates the KafkaProducer if the producer throws an error that is an instance of
     * InvalidPidMappingException exception. This happens if there is no activity from the
     * producer for a given interval of time (transactional.id.expiration.ms)
     *
     * @param throwableFlowable the Flowable throwable from the method that failed
     * @return a Flowable of string that confirms if the exception was an instanceOf InvalidPidMappingException
     *     else a Flowable of error is returned.
     * @see <a href="https://kafka.apache.org/documentation/#brokerconfigs_transactional.id.expiration.ms">transactional.id.expiration.ms</a>
     * @see <a href="https://tracelink.jira.com/browse/TLNK-40706">Kafka Bug TLNK-40706</a>
     */
    private Flowable<Object> recreateProducerOnInvalidPidMappingException(Flowable<Throwable> throwableFlowable) {
        return throwableFlowable.flatMap(throwable -> {
            boolean isInvalidPidMappingException = throwable.getCause() instanceof InvalidPidMappingException
                    || throwable instanceof InvalidPidMappingException;

            if (isInvalidPidMappingException) {
                contextLogger.warn("Recreating kafka producer because of isInvalidPidMappingException");
                return MPFConfigRetrieverRegistry.getInstance()
                        .getTlMpfConfigRetriever()
                        .getKafkaBootstrapServerAddress()
                        .doOnError(err -> contextLogger.error("Fail to get bootstrap address", err))
                        .flatMapCompletable(this::createKafkaProducer)
                        .subscribeOn(Schedulers.io())
                        .andThen(Flowable.just(""));
            }
            return Flowable.error(throwable);
        });
    }

    private boolean isErrorMessageType(String messageType) {
        return messageType != null && messageType.equals(errorMessageType);
    }

    private Single<List<MPFMessageController>> buildMPFMessageControllers(MessageInternal messageInternal) {
        return getMessageProcessors(messageInternal)
                .flatMap(processors -> Observable.fromIterable(processors.getRight())
                        .flatMapSingle(messageProcessor -> buildMPFMessageController(processors.getLeft(),
                                messageProcessor))
                        .toList()
                );
    }

    Single<MPFMessageController> buildMPFMessageController(MessageInternal messageInternal,
                                                           TLMessageProcessor messageProcessor) {
        return MPFMessageController
                .builder()
                .withTLMessageProcessor(messageProcessor)
                .withMPFMessageInternal(messageInternal)
                .withModuleContext(messageProcessor.getModuleContext())
                .withVertx(vertx)
                .withContextReqs(contextReqs)
                .build();
    }

    private Single<Pair<MessageInternal, List<TLMessageProcessor>>> getMessageProcessors(
            MessageInternal mpfMessageInternal) {
        return Single.just(mpfMessageInternal)
                .flatMap(messageInternal -> {

                    MPFHeaderInternal mpfHeader = mpfMessageInternal.getMpfHeaderInternal();
                    DNPMessageHeaderInternal messageHeader = mpfMessageInternal.getDnpMessageHeaderInternal();
                    MPFMessageClass messageClass = mpfHeader.getMessageClass();

                    return getMessageHandlerFQNs(mpfHeader, messageHeader)
                            .flatMap(msgHandlerFQNs -> {
                                TLMessageHandlersRepo repository;
                                switch (messageClass) {
                                    case FACT:
                                        //Notification handler
                                        repository = messageHandlerRegistry.getNotificationHandlers();
                                        break;
                                    case REQUEST:
                                        //Activity handler
                                        repository = messageHandlerRegistry.getActivityHandlers();
                                        break;
                                    case RESPONSE:
                                    case START_MESSAGE_PROCESSING:
                                    case END_MESSAGE_PROCESSING:
                                    case ERR_RESPONSE:
                                        //All four of these are for decider handlers
                                        repository = messageHandlerRegistry.getDeciderHandlers();
                                        break;
                                    default:
                                        String errMsg = "Invalid message class: " + messageClass;
                                        return Single.error(new MPFInternalServerErrorException(errMsg));
                                }

                                return getMessageProcessorsFromRepo(
                                        msgHandlerFQNs.stream()
                                                .map(Pair::getRight)
                                                .collect(Collectors.toList()), repository,
                                        mpfHeader.getInputMessageType())
                                        .map(processorList -> Pair.of(mpfMessageInternal.clone()
                                                        .withDnpMessageHeaderInternal(msgHandlerFQNs.get(0).getLeft()),
                                                processorList));
                            });
                });
    }

    private Single<List<Pair<DNPMessageHeaderInternal, String>>> getMessageHandlerFQNs(MPFHeaderInternal mpfHeader,
                                                       DNPMessageHeaderInternal dnpMessageHeaderInternal) {
        MPFMessageClass messageClass = mpfHeader.getMessageClass();
        Set<String> messageServices;
        // Means this is pub sub for fact
        if (MPFMessageClass.FACT.equals(messageClass) && mpfHeader.getDestinationMessageService() == null) {
            messageServices = messageHandlerRegistry.getNotificationHandlers()
                    .getNotificationMessageServicesForMessageType(mpfHeader.getInputMessageType());
        } else {
            // For facts, it could also have a destination service if it's a retry instead of the first time publish
            messageServices = Set.of(mpfHeader.getDestinationMessageService());
        }

        return Observable.fromIterable(messageServices)
                .flatMapSingle(messageService ->
                        includePrefixForFQN(dnpMessageHeaderInternal, messageService, mpfHeader))
                .toList();
    }

    private Single<Pair<DNPMessageHeaderInternal, String>> includePrefixForFQN(
            DNPMessageHeaderInternal dnpMessageHeaderInternal,
            String messageServiceName, MPFHeaderInternal mpfHeader) {
        String messageType = mpfHeader.getInputMessageType();
        String appName = moduleContext.getAppName();
        String owner = dnpMessageHeaderInternal.getContextualOwner();
        boolean isDecider = DeciderMessageUtils.isDeciderMessageClass(mpfHeader.getMessageClass());

        return PropertiesUtils.disableRouting()
                ? Single.just(
                Pair.of(dnpMessageHeaderInternal, StringUtils.joinWith(":", messageServiceName, messageType)))
                : prefixLookupManager.getMsgHandlerPrefix(appName, owner, messageServiceName, messageType, isDecider,
                        dnpMessageHeaderInternal)
                .map(pair -> Pair.of(pair.getLeft(),
                        pair.getRight() + StringUtils.joinWith(":", messageServiceName, messageType)));
    }

    private static final String DEFAULT_DECIDER_MESSAGE_TYPE = "*";

    private Single<List<TLMessageProcessor>> getMessageProcessorsFromRepo(List<String> messageHandlerFQNs,
                                                                          TLMessageHandlersRepo messageHandlersRepo,
                                                                          String messageType) {
        return Observable.fromIterable(messageHandlerFQNs)
                .map(messageHandlerFQN -> {
                    Optional<TLMessageProcessor> messageProcessorOptional =
                            messageHandlersRepo.getMessageHandler(messageHandlerFQN);
                    if (messageProcessorOptional.isEmpty()) {
                        if (messageHandlersRepo instanceof TLDecidersRepo) {
                            messageLogger.debug("Lookup default decider for {}", messageHandlerFQN);
                            // look up if there is a default decider
                            String defaultDeciderFQN = messageHandlerFQN
                                    .replace(messageType, DEFAULT_DECIDER_MESSAGE_TYPE);
                            messageProcessorOptional = messageHandlersRepo.getMessageHandler(defaultDeciderFQN);
                        }
                    }
                    if (messageProcessorOptional.isEmpty()) {
                        messageLogger.info("Message handler {} not found, "
                                + "the message is not for this app?", messageHandlerFQN);
                    }
                    return messageProcessorOptional;
                })
                .filter(Optional::isPresent)
                .map(Optional::get)
                .toList();
    }

    public static class MPFConsumerConfig {
        private int consumerPollIntervalMs;
        private int consumerMaxPollRecords;
        private int maxMessageProcessingTimeInMins;
        private String consumerGroupName;
        private Set<String> topicsToPoll;
        private String deadletterQueueTopicName;

        public String getDeadletterQueueTopicName() {
            return deadletterQueueTopicName;
        }

        public MPFConsumerConfig withDeadletterQueueTopicName(String deadletterQueueTopicName) {
            this.deadletterQueueTopicName = deadletterQueueTopicName;
            return this;
        }

        public int getConsumerPollIntervalMs() {
            return consumerPollIntervalMs;
        }

        public MPFConsumerConfig withConsumerPollIntervalMs(int consumerPollIntervalMs) {
            this.consumerPollIntervalMs = consumerPollIntervalMs;
            return this;
        }

        public int getConsumerMaxPollRecords() {
            return consumerMaxPollRecords;
        }

        public MPFConsumerConfig withConsumerMaxPollRecords(int consumerMaxPollRecords) {
            this.consumerMaxPollRecords = consumerMaxPollRecords;
            return this;
        }

        public int getMaxMessageProcessingTimeInMins() {
            return maxMessageProcessingTimeInMins;
        }

        public MPFConsumerConfig withMaxMessageProcessingTimeInMins(int maxMessageProcessingTimeInMins) {
            this.maxMessageProcessingTimeInMins = maxMessageProcessingTimeInMins;
            return this;
        }


        public String getConsumerGroupName() {
            return consumerGroupName;
        }

        public MPFConsumerConfig withConsumerGroupName(String consumerGroupName) {
            this.consumerGroupName = consumerGroupName;
            return this;
        }


        public Set<String> getTopicsToPoll() {
            return topicsToPoll;
        }

        public MPFConsumerConfig withTopicsToPoll(Set<String> topicsToPoll) {
            this.topicsToPoll = topicsToPoll;
            return this;
        }

        @Override
        public String toString() {
            return Json.encode(this).orElse("InvalidConfig");
        }
    }

    static class MessageWrapper {
        MPFKafkaMessageInternal inputKafkaMessage;
        MessageInternal inputMessageInternal;
        Throwable throwable;

        public MessageWrapper withInputKafkaMessage(MPFKafkaMessageInternal inputKafkaMessage) {
            this.inputKafkaMessage = inputKafkaMessage;
            return this;
        }

        public MessageWrapper withInputMessageInternal(MessageInternal inputMessageInternal) {
            this.inputMessageInternal = inputMessageInternal;
            return this;
        }

        public MessageWrapper withThrowable(Throwable throwable) {
            this.throwable = throwable;
            return this;
        }
    }
}
