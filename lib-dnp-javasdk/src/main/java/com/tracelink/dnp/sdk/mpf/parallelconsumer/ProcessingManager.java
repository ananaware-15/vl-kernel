/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workclassifications.WorkClassification;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.BaseWorkQueueManager;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.ConcurrentHashSet;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Class responsible for managing processors for parallel consumer.
 *
 * Created by Alex Stucki on 17DEC2024
 */
public class ProcessingManager {

    private final BaseWorkQueueManager workQueueManager;
    private final OffsetManager offsetManager;
    private final MPFController controller;
    private final ContextLogger logger;
    private final AtomicBoolean isShuttingDown = new AtomicBoolean(false);
    private final Set<TopicPartition> activePartitions = new ConcurrentHashSet<>();
    private final Map<WorkClassification, List<Flowable<KafkaConsumerRecord<String, String>>>> processors =
            new ConcurrentHashMap<>();
    private final long processorPollingDelayMs;

    /**
     * Constructor.
     *
     * @param controller            MPF Controller
     * @param workQueueManager      Work Queue Manager
     * @param offsetManager         Offset Manager
     * @param processorPollingDelay Delay between polls when no work is available in the work queue
     * @param logger                Context Logger
     */
    public ProcessingManager(MPFController controller, BaseWorkQueueManager workQueueManager,
                             OffsetManager offsetManager, long processorPollingDelay, ContextLogger logger) {
        this.controller = controller;
        this.workQueueManager = workQueueManager;
        this.offsetManager = offsetManager;
        this.processorPollingDelayMs = processorPollingDelay;
        this.logger = logger;
    }

    /**
     * Create processors for the given work classification and start processing records as the become available.
     *
     * @param processorClasses  Processor classes to create processors for
     */
    public void startProcessing(List<? extends WorkClassification> processorClasses) {
        processorClasses.forEach(this::createProcessors);
    }

    private void createProcessors(WorkClassification workClassification) {
        logger.info("Creating {} processors for work classification {}",
                workClassification.getNumberOfProcessors(), workClassification.getWorkClassification());
        List<Completable> completables = new ArrayList<>();
        for (int i = 0; i < workClassification.getNumberOfProcessors(); i++) {
            Flowable<KafkaConsumerRecord<String, String>> processor =
                    createProcessor(workClassification, i);
            processors.computeIfAbsent(workClassification,
                    classification -> new ArrayList<>()).add(processor);
            completables.add(processor.concatMapCompletable(this::processRecord)
                    .doOnError(err -> handleError(workClassification.getWorkClassification(), err)));
                    //.subscribe();
        }
        Completable.mergeDelayError(completables).subscribe();
    }

    private Flowable<KafkaConsumerRecord<String, String>> createProcessor(WorkClassification workClassification,
                                                                          int processorNumber) {
        logger.info("Creating processor {} for work classification {}", processorNumber, workClassification);
        return Flowable.<KafkaConsumerRecord<String, String>>generate(emitter -> {
            if (isShuttingDown.get()) {
                emitter.onComplete();
                return;
            }

            Optional<KafkaConsumerRecord<String, String>> recordOptional =
                    workQueueManager.takeRecord(workClassification);
            if (recordOptional.isPresent()) {
                logger.info("Processor {} for class {} is processing a record",
                        processorNumber, workClassification);
                emitter.onNext(recordOptional.get());
            } else {
                // If no record is available, we complete the current cycle
                // This will trigger the repeatWhen operator
                emitter.onComplete();
            }
        }).repeatWhen(completed -> completed.delay(processorPollingDelayMs, TimeUnit.MILLISECONDS, Schedulers.io())
                        .takeWhile(v -> !isShuttingDown.get()))
                .doOnComplete(() -> logger.info("Processor for {} completed", workClassification));
    }

    private Completable processRecord(KafkaConsumerRecord<String, String> record) {
        logger.info("Processing record from topic {} and partition {}", record.topic(), record.partition());
        TopicPartition topicPartition = new TopicPartition(record.topic(), record.partition());
        activePartitions.add(topicPartition);
        logger.info("Active partitions size after add: {}", activePartitions.size());
        return controller.processConsumerRecord(record)
                .doOnComplete(() -> {
                    offsetManager.onCompletedProcessing(record);
                    workQueueManager.onCompletedProcessing(record);
                    activePartitions.remove(topicPartition);
                })
                .doOnError(err -> {
                    logger.error("Error encountered processing record from topic {} and partition {}",
                            record.topic(), record.partition(), err);
                    activePartitions.remove(topicPartition);
                });
    }

    private void handleError(String workClassification, Throwable throwable) {
        logger.error("Error processing workClassification "
                + workClassification + ": " + throwable.getMessage(), throwable);
        // TODO TL-59793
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
        //TODO TL-59796
    }
}
