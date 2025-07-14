/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsMessage;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordImpl;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.INITIAL_DELAY_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.MESSAGE_ID_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.QUEUE_URL_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIPT_HANDLE_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIVE_COUNT_HEADER;

/**
 * Class for receiving messages from SQS when parallel consumer is enabled.
 * <p>
 * Created by Jackson Powell on 12JUN2025
 */
public class ParallelSqsConsumer {
    private final MPFSqsClient mpfSqsClient;
    private final TLMessagePipelineManager messagePipelineManager;
    private TLMessagePipeline messagePipeline;
    private final ContextLogger logger;
    private final PartitionQueueManager partitionQueueManager;
    private final Set<TopicPartition> pausedPartitions;
    private final Set<TopicPartition> seenPartitions;
    private final AtomicInteger consecutiveEmptyPollResponses;
    private Disposable pollingDisposable;
    private long pollIntervalMs;

    /**
     * Constructor for parallel SQS consumer.
     *
     * @param messagePipelineManager Message pipeline manager for application for which to poll SQS
     */
    public ParallelSqsConsumer(TLMessagePipelineManager messagePipelineManager) {
        this.messagePipelineManager = messagePipelineManager;
        this.logger = messagePipelineManager.getContextLogger().createChildLogger();
        this.partitionQueueManager = messagePipelineManager.getSqsPartitionQueueManager();
        this.pausedPartitions = new HashSet<>();
        this.seenPartitions = new HashSet<>();
        this.consecutiveEmptyPollResponses = new AtomicInteger(0);
        this.mpfSqsClient = messagePipelineManager.getMpfSqsClient();
    }

    /**
     * Start polling messages from SQS.
     *
     * @param messagePipeline the pipeline to start polling messages for
     */
    public void start(TLMessagePipeline messagePipeline) {
        this.messagePipeline = messagePipeline;
        if (pollingDisposable == null || pollingDisposable.isDisposed()) {
            consecutiveEmptyPollResponses.set(messagePipeline.getSqsConfig().getMpfSqsResumeAfterEmptyPolls());
            this.pollIntervalMs = messagePipeline.getSqsConfig().getMpfSqsPollIntervalInMs();
            pollingDisposable = poll().subscribeOn(Schedulers.io())
                    .doOnSubscribe(ign -> logger.info("Started SQS polling"))
                    .doOnComplete(() -> logger.info("Completed SQS polling"))
                    .subscribe();
        } else {
            // can restart polling if need to update poll interval config.
            updatePollInterval(messagePipeline);
        }
    }

    /**
     * Stop polling messages from SQS.
     */
    public void stop() {
        if (pollingDisposable != null) {
            pollingDisposable.dispose();
            logger.info("SQS polling stopped");
        }
        Optional.ofNullable(seenPartitions).ifPresent(Set::clear);
    }

    /**
     * If the configured SQS polling interval was updated, restart the polling to use the new interval.
     *
     * @param newPipeline Updated message pipeline config that may have updated polling interval.
     */
    private void updatePollInterval(TLMessagePipeline newPipeline) {
        if (newPipeline.getSqsConfig().getMpfSqsPollIntervalInMs() != this.pollIntervalMs) {
            stop();
            this.pollIntervalMs = newPipeline.getSqsConfig().getMpfSqsPollIntervalInMs();
            start(newPipeline);
        }
    }

    /**
     * Reset counter for consecutive empty SQS polls when a message is sent to SQS.
     */
    public void onMessageSentToSqs() {
        consecutiveEmptyPollResponses.set(0);
    }

    /**
     * Setup SQS polling loop on the configured SQS poll interval.
     *
     * @return Completable
     */
    private Completable poll() {
        return pollSqsAndResume()
                .onErrorComplete(error -> {
                    logger.error("Error polling SQS", error);
                    return true;
                })
                .doOnComplete(() -> logger.debug("Completed SQS poll"))
                .repeatWhen(completed -> completed.delay(messagePipeline.getSqsConfig().getMpfSqsPollIntervalInMs(),
                        TimeUnit.MILLISECONDS, Schedulers.io()))
                .doOnComplete(() -> logger.info("Completed all SQS polling"))
                .doOnError(err -> logger.error("Error encountered while SQS polling", err))
                .doOnTerminate(() -> logger.info("SQS polling terminated"));
    }

    /**
     * Poll SQS and resume kafka message consumption if needed
     *
     * @return Completable
     */
    protected Completable pollSqsAndResume() {
        return pollSqs().flatMapCompletable(pollSize -> {
            if (pollSize == 0) {
                return resumeKafkaPollingIfNeeded();
            } else {
                if (pollSize > 0) {
                    consecutiveEmptyPollResponses.set(0);
                }
                if (pollSize >= messagePipeline.getMaxNumberSqsMessages()) {
                    return pollSqsAndResume();
                }
            }
            return Completable.complete();
        });
    }

    /**
     * Resume kafka message consumption if enough empty SQS poll responses have been received.
     *
     * @return Completable
     */
    public Completable resumeKafkaPollingIfNeeded() {
        if (!messagePipelineManager.isPausedForSqsProcessing()) {
            return Completable.complete();
        }
        return Single.fromCallable(() -> {
            int consecutiveEmptyPolls = consecutiveEmptyPollResponses.addAndGet(1);
            logger.info("Received empty poll response. This is consecutive empty poll number {}",
                    consecutiveEmptyPolls);
            int configuredResumeAfterEmptyPolls = messagePipeline.getSqsConfig().getMpfSqsResumeAfterEmptyPolls();
            return configuredResumeAfterEmptyPolls <= consecutiveEmptyPolls;
        }).flatMapCompletable(maxEmptyPollsExceeded -> {
            if (messagePipelineManager.isPausedForSqsProcessing() && maxEmptyPollsExceeded) {
                logger.info("Max empty SQS poll responses exceeded. Resuming kafka message consumption");
                return messagePipelineManager.resumePipelinesAfterSqsBackoff();
            }
            return Completable.complete();
        });
    }

    /**
     * Polls sqs then adds received messages to sqs partition queues.
     *
     * @return Single of number of messages is the receive message response
     */
    protected Single<Integer> pollSqs() {
        return Single.fromCallable(PropertiesUtils::isLocal)
                .flatMapMaybe(isLocal -> {
                    logger.debug("Polling SQS for messages");
                    if (PropertiesUtils.isLocal()) {
                        logger.debug("Running locally, not polling SQS");
                        return Maybe.just(0);
                    }
                    if (!messagePipeline.canConsumeMessagesFromSqs() || !pausedPartitions.isEmpty()) {
                        logger.debug("Consumer is paused, not polling SQS");
                        return Completable.fromAction(this::resumeSqsPollingIfNeeded)
                                .toSingleDefault(-1)
                                .toMaybe();
                    }
                    return Maybe.empty();
                }).switchIfEmpty(Single.defer(this::receiveSqsMessages));
    }

    /**
     * Poll messages from SQS. If messages are received, adds them to SQS partition queues and pause/resume as needed
     *
     * @return Single of number of messages received from SQS
     */
    private Single<Integer> receiveSqsMessages() {
        return mpfSqsClient.receiveMessagesInMpfSqsQueue(messagePipeline.getMaxNumberSqsMessages())
                .map(response -> {
                    logger.trace("Received response from SQS receiveMessage with {} messages",
                            response.messages().size());
                    List<Pair<MPFSqsMessage, Message>> messages = response.messages().stream()
                            .map(message -> Pair.of(Json.decodeValue(message.body(),
                                            MPFSqsMessage.class).orElseThrow(err ->
                                            new IllegalStateException("Failed to decode MPFSqsMessage", err)),
                                    message))
                            .collect(Collectors.toList());
                    for (Pair<MPFSqsMessage, Message> message : messages) {
                        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(
                                message.getLeft().getTopic(), message.getLeft().getPartition(),
                                message.getLeft().getOffset(), message.getLeft().getKey(),
                                message.getLeft().getValue());
                        consumerRecord.headers().add(RECEIPT_HANDLE_HEADER,
                                message.getRight().receiptHandle().getBytes(StandardCharsets.UTF_8));
                        consumerRecord.headers().add(QUEUE_URL_HEADER,
                                mpfSqsClient.getSqsQueueUrl().getBytes(StandardCharsets.UTF_8));
                        consumerRecord.headers().add(INITIAL_DELAY_HEADER,
                                messagePipeline.getSqsConfig().getMpfSqsInitialDelayInSeconds()
                                        .toString().getBytes(StandardCharsets.UTF_8));
                        consumerRecord.headers().add(RECEIVE_COUNT_HEADER,
                                message.getRight().attributes()
                                        .get(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT)
                                        .getBytes(StandardCharsets.UTF_8));
                        String messageId = message.getRight().messageId();
                        consumerRecord.headers().add(MESSAGE_ID_HEADER, messageId.getBytes(StandardCharsets.UTF_8));
                        KafkaConsumerRecord<String, String> record = new KafkaConsumerRecord<>(
                                new KafkaConsumerRecordImpl<>(consumerRecord));
                        TopicPartition topicPartition = new TopicPartition(record.topic(),
                                record.partition());
                        logger.info("Received message {} for partition {} and offset {} from SQS",
                                messageId, topicPartition, record.offset());
                        partitionQueueManager.addRecord(record).ifPresent(partition -> {
                            logger.info("Pausing SQS polling for partition {}", partition);
                            pausedPartitions.add(partition);
                        });
                        if (!seenPartitions.contains(topicPartition)) {
                            messagePipeline.onPartitionsSeenInSqs(topicPartition);
                            seenPartitions.add(topicPartition);
                        }
                    }
                    resumeSqsPollingIfNeeded();
                    return messages.size();
                });
    }

    /**
     * Resumes polling from SQS if all SQS partition queue sizes have gone back below the resume threshold.
     */
    private void resumeSqsPollingIfNeeded() {
        if (!pausedPartitions.isEmpty()) {
            Set<TopicPartition> partitionsToResume = new HashSet<>();
            for (TopicPartition partition : pausedPartitions) {
                if (partitionQueueManager.canContinueQueue(partition)) {
                    partitionsToResume.add(partition);
                }
            }
            if (!partitionsToResume.isEmpty()) {
                pausedPartitions.removeAll(partitionsToResume);
                logger.info("Resuming partitions {} for SQS polling. Partitions {} are still paused",
                        partitionsToResume, pausedPartitions);
            }
        }
    }
}