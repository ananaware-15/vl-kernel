/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.kafka.client.config.TLKafkaConsumerConfig;

import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.vertx.core.AsyncResult;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;

import org.apache.kafka.clients.consumer.CommitFailedException;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * MPF Kafka Consumer. Contains all generic kafka consumer operations.
 * All business logic will be found in MPF Controller class.
 */
public class MPFKafkaConsumer {

    private final Vertx vertx;
    private final ContextLogger contextLogger;
    private final MPFKafkaConfig config;
    private KafkaConsumer kafkaConsumer;
    private final CountDownLatch shutdownLatch = new CountDownLatch(1);
    private volatile boolean shuttingDown = false;
    private volatile boolean processing = false;
    private Observable<KafkaConsumerRecord> consumerRecordObservable;

    private final AtomicBoolean isConsumerPaused = new AtomicBoolean(false);
    private long pollWhileConsumerIsPausedTimerId;

    private static final int MAX_PROCESSING_TIME_DEFAULT = 1;
    private static final int MS_PER_MIN = 60 * 1000;

    /**
     * Constructor for MPFConsumer
     *  @param vertx                  vertx
     * @param moduleContext          module context
     * @param messageHandlerRegistry Registry of all the app's message handlers
     * @param config                 MPFConsumerConfig
     * @param contextReqs            Required objects to create a context
     */
    public MPFKafkaConsumer(Vertx vertx, ModuleContext moduleContext, TLMessageHandlerRegistry messageHandlerRegistry,
                            MPFKafkaConfig config, MPFContextReqsCarrier contextReqs) {
        this.vertx = vertx;
        this.contextLogger = MessageUtils.createContextLogger(moduleContext, this.getClass().getName());
        this.config = config;
        MPFController.init(vertx, moduleContext, contextReqs, messageHandlerRegistry, config);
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
                                .andThen(MPFKafkaProducer.getInstance().createKafkaProducer(bootstrapServerAddress))
                );
    }

    /**
     * Create kafka consumer.
     *
     * @param bootstrapServerAddress bootstrap server address
     * @return completable
     */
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
                            (config.getMaxMessageProcessingTimeInMins() > 0
                                    ? config.getMaxMessageProcessingTimeInMins()
                                    : MAX_PROCESSING_TIME_DEFAULT)
                                    * MS_PER_MIN)
                    .build();

            Map<String, String> consumerConfigs = kafkaConsumerConfig.toMap();

            //TODO Replace this with a field in TLKafkaConsumerConfig
            consumerConfigs.put("max.poll.records", String.valueOf(config.getConsumerMaxPollRecords()));

            kafkaConsumer = KafkaConsumer.create(vertx, consumerConfigs);
            if (isConsumerPaused.get()) {
                kafkaConsumer.pause();
            }

            pollWhileConsumerIsPausedTimerId = vertx.setPeriodic(kafkaConsumerConfig.getMaxPollIntervalMs() / 2,
                    (id) -> {
                        if (isConsumerPaused.get() && !processing) {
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
                        .doOnComplete(() -> contextLogger.debug("Successfully Subscribe topics: {}",
                                config.getTopicsToPoll()))
                        .doOnError(err -> contextLogger.error("Fail to create kafka consumer", err)));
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
                                processDisposable -> {
                                    if (shuttingDown) {
                                        stop();
                                    }
                                }
                        )
                )
                .doOnError(err -> contextLogger.error("Fail to init consumer", err))
                .doOnComplete(() -> contextLogger.debug("Successfully init MPFConsumer"))
                : Completable.complete();
    }

    /**
     * The method to stop poll.
     *
     * @return Completable
     */
    public Completable stopPoll() {
        return Completable.fromRunnable(() -> {
            vertx.cancelTimer(pollWhileConsumerIsPausedTimerId);
            shuttingDown = true;
            if (processing) {
                stop();
            }
            Try.run(shutdownLatch::await);
        });
    }

    /**
     * Stops polling on the consumer.
     *
     * @return disposable
     */
    private Disposable stop() {
        return kafkaConsumer.rxUnsubscribe()
                .doOnComplete(() -> contextLogger.info("Consumer unsubscribe successfully"))
                .doOnError(err -> contextLogger.info("Consumer failed to unsubscribe", err))
                .doFinally(shutdownLatch::countDown)
                .subscribe();
    }

    /**
     * Checks whether polling is shutting down for this MPFConsumer.
     *
     * @return true if shutting down, false otherwise.
     */
    public boolean isShuttingDown() {
        return shuttingDown;
    }

    /**
     * Starts polling con the consumer.
     *
     * @return observable disposable
     */
    private Observable<Disposable> poll() {
        return consumerRecordObservable
                .doOnNext(record -> mpfStartProcess())
                .flatMapSingle(consumerRecord -> MPFController.getInstance().processConsumerRecord(consumerRecord))
                .map(consumerCommit -> (boolean) consumerCommit ? commitToKafka() : Completable.complete())
                .map(completable ->
                        ((Completable) completable).doFinally(this::mpfEndProcess)
                                .subscribe(
                                        () -> contextLogger.debug("Successfully end the process"),
                                        err -> contextLogger.error("Failed to end the process", err)
                                )
                );
    }

    /**
     * Marks the consumer as currently processing. We only want to process one message at a time.
     *
     */
    private synchronized void mpfStartProcess() {
        if (isConsumerPaused.get()) {
            throw new IllegalStateException("Message processing should be paused");
        } else if (!processing) {
            processing = true;
            kafkaConsumer.pause();
        } else {
            throw new IllegalStateException("old message process is not completed");
        }
    }

    /**
     * Marks the consumer as not processing. We only want to process one message at a time.
     *
     */
    private synchronized void mpfEndProcess() {
        if (processing) {
            processing = false;
            if (!shuttingDown && !isConsumerPaused.get()) {
                kafkaConsumer.resume();
            }
        } else {
            throw new IllegalStateException("message process not started");
        }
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
            }
        });
    }

    /**
     * Allows message consumption to resume.
     * <p>
     * If the Kafka consumer has not been created yet, creates it and the producer.
     * This is to avoid processing messages before the app's modules are finished starting up.
     * <p>
     * If the consumer does exist, manually finds the offset of the last committed message and seeks back to it.
     * This prevents skipped messages after resuming.
     *
     * @return Completable
     */
    public Completable resumeMessageConsumption() {
        if (kafkaConsumer == null) {
            return startPoll(true);
        }
        setKafkaOffsetForResume();
        return Completable.complete();
    }

    /**
     * Sets the kafka offsets for resuming the consumer for message consumption.
     *
     */
    private void setKafkaOffsetForResume() {
        if (isConsumerPaused.getAndSet(false) && !processing) {
            // Retrieve the partitions assigned to this kafka consumer.
            kafkaConsumer.assignment((response) -> {
                AsyncResult<Set<io.vertx.kafka.client.common.TopicPartition>> asyncResultPartitions =
                        (AsyncResult<Set<io.vertx.kafka.client.common.TopicPartition>>) response;
                if (asyncResultPartitions.succeeded()) {
                    Set<io.vertx.kafka.client.common.TopicPartition> partitions = asyncResultPartitions.result();
                    // For each partition get its last committed offset.
                    for (io.vertx.kafka.client.common.TopicPartition partition : partitions) {
                        kafkaConsumer.committed(partition, (responseOffset) -> {
                            AsyncResult<io.vertx.kafka.client.consumer.OffsetAndMetadata> asyncResultOffset =
                                    (AsyncResult<io.vertx.kafka.client.consumer.OffsetAndMetadata>) responseOffset;
                            if (asyncResultOffset.succeeded()) {
                                // Seek back to the last committed offset and resume the kafka consumer on completion.
                                kafkaConsumer.seek(partition, asyncResultOffset.result().getOffset(),
                                        (voidAsyncResult) -> kafkaConsumer.resume());
                            } else {
                                // If there was no seek for any reason, still resume the kafka consumer.
                                kafkaConsumer.resume();
                            }
                        });
                    }
                    if (partitions.isEmpty()) {
                        kafkaConsumer.resume();
                    }
                } else {
                    kafkaConsumer.resume();
                }
            });
        }
    }

    /**
     * Attempt to commit to Kafka after processing a message poll.
     * If the commit fails due to the consumer timing out, the consumer will be recreated.
     *
     * @return Completable result of committing to Kafka
     */
    private Completable commitToKafka() {
        return kafkaConsumer.rxCommit()
                .onErrorResumeNext(e -> {
                            if (e instanceof CommitFailedException) {
                                stop();
                                return startPoll(true).andThen(Completable.error(e));
                            }
                            return Completable.error(e);
                        }
                );
    }
}
