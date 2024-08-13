/*
 *  Copyright (C) 2024. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.controller;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.sdk.context.worldview.common.MPFBatchMetricRegistry;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.kafka.OffsetTracker;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.repo.TLDeciderHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLErrorHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLTransactionWorkflowHandlersRepo;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.isTransactionWorkflowClass;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CLASS_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_ERROR_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_SKIP_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_SUCCESS_COUNTER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.COLON_DELIMITER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_TRANSACTION_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TRANSACTION_WORKFLOW_MESSAGE_SERVICE;

/**
 * MPF Controller handles all business logic for processing messages.
 * Created by alyman on 27Oct2021
 */
public class MPFController {
    private final PrefixLookupManager prefixLookupManager;
    private final MPFKafkaConfig config;
    private final TLMessagePipelineManager pipelineManager;
    private final String appName;

    private final Map<MPFMessageClass, Counter> successCounters = new HashMap<>();
    private final Map<MPFMessageClass, Counter> errorCounters = new HashMap<>();
    private final Map<MPFMessageClass, Counter> skipCounters = new HashMap<>();

    private final MPFBatchMetricRegistry mpfMetricRegistry;

    /**
     * Private constructor for creating MPF Controller.
     * Should be retrieved using getInstance() after calling init() to initialize.
     *
     * @param pipelineManager        Pipeline Manager for the app
     * @param config                 kafka configuration
     */
    public MPFController(TLMessagePipelineManager pipelineManager, MPFKafkaConfig config) {
        this.mpfMetricRegistry = new MPFBatchMetricRegistry(MPFController.class, pipelineManager.getModuleContext());
        this.pipelineManager = pipelineManager;
        this.appName = pipelineManager.getModuleContext().getApplicationName();
        this.prefixLookupManager = pipelineManager.getContextReqs().getPrefixLookupManager();
        this.config = config;

        buildControllerMetrics();
    }

    /**
     * Builds the controller metrics objects.
     */
    private void buildControllerMetrics() {
        DefaultMetricRegistry registry = DefaultMetricRegistry.instance(pipelineManager.getModuleContext());
        for (MPFMessageClass messageClass : MPFMessageClass.values()) {
            successCounters.put(messageClass, registry.counter(this.getClass(), MESSAGE_SUCCESS_COUNTER,
                    Pair.of(MESSAGE_CLASS_TAG, messageClass.name())));
            errorCounters.put(messageClass, registry.counter(this.getClass(), MESSAGE_ERROR_COUNTER,
                    Pair.of(MESSAGE_CLASS_TAG, messageClass.name())));
            skipCounters.put(messageClass, registry.counter(this.getClass(), MESSAGE_SKIP_COUNTER,
                    Pair.of(MESSAGE_CLASS_TAG, messageClass.name())));
        }
    }

    private TLMessageHandlerRegistry getMessageHandlerRegistry() {
        return pipelineManager.getMessageHandlerRegistry();
    }

    /**
     * Processes the consumer record without batchProcessing. Top method called by MPFKafkaConsumer.
     * Decodes the input kafka message to determine the version of the incoming request,
     * captures metrics, skips the message if it needs to be skipped, sends the message
     * to all relevant processors, uploads the message to s3, creates the kafka message
     * to be saved in kafka. Either the Kafka Producer or Kafka Consumer will commit the message.
     *
     * @param consumerRecord incoming consumer record from MPFKafkaConsumer
     * @param messageAdapter MessageAdapter for polled message
     * @return Completable
     */
    public Completable processConsumerRecord(KafkaConsumerRecord<String, String> consumerRecord,
                                                 MessageAdapter messageAdapter) {
        return Completable.fromAction(() -> {
            messageAdapter.getMessageLogger().debug(() -> "Kafka message is from topic "
                    + consumerRecord.topic() + " and partition " + consumerRecord.partition() + " and is "
                    + MessageUtils.censorAuthZToken(consumerRecord.value()));
            messageAdapter.captureKafkaThrottleMetric();
        })
        .observeOn(Schedulers.io())
        .andThen(getApplicationHaveTransactionRuntimeService(RedisClientHolder
                .getInstance(pipelineManager.getVertx()), appName, messageAdapter.getMessageLogger())
                .flatMapCompletable(messageServices -> Completable.fromAction(() ->
                        checkIfNeedToBeSkipped(messageAdapter, messageServices))))
        .andThen(Single.defer(messageAdapter::shouldMessageBeSkipped)
                .flatMapCompletable(shouldBeSkipped -> {
                    if (shouldBeSkipped) {
                        // skip the record
                        Optional.ofNullable(skipCounters.get(messageAdapter.getMessageClass()))
                                .ifPresent(Counter::increment);
                        messageAdapter.getMessageLogger().debug(() -> "Message being skipped with object id: "
                                + messageAdapter.getS3ObjectId());

                        return Completable.fromAction(() ->
                                messageAdapter.getMessageLogger().info("Skipping message. Successfully committed"
                                                + " message to kafka with s3 object id: {}",
                                        messageAdapter.getS3ObjectId()));
                    } else {
                        return messageAdapter.retrievePayload()
                                .andThen(Completable.defer(() -> processRecord(messageAdapter, consumerRecord, null)
                                        .andThen(Completable.defer(messageAdapter::setMessageStateInRedis))
                                        .doOnComplete(() ->  messageAdapter.getMessageLogger()
                                                .info("Successfully processed and committed message to kafka "
                                                        + "with s3 object id: {}", messageAdapter.getS3ObjectId()))
                                        .onErrorResumeNext(err -> {
                                            messageAdapter.setErrorMessageState();
                                            if (MPFErrorHandlingUtil.isS3ThrottlingException(err)) {
                                                return messageAdapter.setMessageStateInRedis()
                                                        .andThen(Completable.defer(() -> Completable.error(err)));
                                            }
                                            messageAdapter.getMessageLogger().error("Failed to process message."
                                                    + " Something went wrong, committing the message with exception",
                                                    err);
                                            // TODO For notification handlers, only retry those failed ones
                                            return messageAdapter.setMessageStateInRedis();
                                        })));
                    }
                }))
        .onErrorResumeNext(err -> {
            messageAdapter.setErrorMessageState();
            if (MPFErrorHandlingUtil.isS3ThrottlingException(err)) {
                messageAdapter.getMessageLogger().error("S3 rate-limiting exception encountered for message with key "
                                + messageAdapter.getS3ObjectId() + ", publishing message to SQS to backoff and retry",
                        err);
                return messageAdapter.setMessageStateInRedis()
                        .andThen(Completable.defer(() -> Completable.error(err)));
            }
            messageAdapter.getMessageLogger().error("Error occurred while processing message before reaching Adapter. "
                    + "Committing message with exception.", err);
            return messageAdapter.setMessageStateInRedis();
        })
        .observeOn(Schedulers.io());
    }

    /**
     * Processes the consumer record with batchProcessing. Top method called by MPFKafkaConsumer.
     * Decodes the input kafka message to determine the version of the incoming request,
     * captures metrics, skips the message if it needs to be skipped, sends the message
     * to all relevant processors, uploads the message to s3, creates the kafka message
     * to be saved in kafka. Either the Kafka Producer or Kafka Consumer will commit the message.
     *
     * @param consumerRecord incoming consumer record from MPFKafkaConsumer
     * @param messageAdapter MessageAdapter for polled message
     * @param offsetTracker track which messages eligible for commit
     * @return Completable
     */
    public Completable processConsumerRecordWithBatchProcessing(KafkaConsumerRecord<String, String> consumerRecord,
                                                                    MessageAdapter messageAdapter,
                                                                    OffsetTracker offsetTracker) {
        AtomicReference<Timer.Sample> sample = new AtomicReference<>();
        return Completable.fromAction(() -> {
            messageAdapter.getMessageLogger().debug(() -> "Kafka message is from topic "
                    + consumerRecord.topic() + " and partition " + consumerRecord.partition() + " and is "
                    + MessageUtils.censorAuthZToken(consumerRecord.value()));
            messageAdapter.captureKafkaThrottleMetric();
            updateRecordWithMessageId(messageAdapter, consumerRecord, offsetTracker);

        })
        .observeOn(Schedulers.io())
        .andThen(getApplicationHaveTransactionRuntimeService(RedisClientHolder
                .getInstance(pipelineManager.getVertx()), appName, messageAdapter.getMessageLogger())
                .flatMapCompletable(messageServices -> Completable.fromAction(() ->
                        checkIfNeedToBeSkipped(messageAdapter, messageServices))))
        .andThen(Single.defer(messageAdapter::shouldMessageBeSkipped)
                .flatMapCompletable(shouldBeSkipped -> {
                    sample.set(Timer.start());
                    if (shouldBeSkipped) {
                        // skip the record
                        Optional.ofNullable(skipCounters.get(messageAdapter.getMessageClass()))
                                .ifPresent(Counter::increment);
                        messageAdapter.getMessageLogger().debug(() -> "Message being skipped with object id: "
                                + messageAdapter.getS3ObjectId());
                        return offsetTracker.setHandlers(consumerRecord, Map.of())
                                .flatMapCompletable(procAndPayload -> wrapInMetricsCompletable(offsetTracker
                                                .postMessageProcessing(consumerRecord, true),
                                        "message.post.process"))
                                .doOnComplete(() ->
                                        messageAdapter.getMessageLogger().debug("Skipping message. Successfully "
                                                        + "committed message to kafka with s3 object id: {}",
                                                messageAdapter.getS3ObjectId()));
                    } else {
                        return messageAdapter.retrievePayload()
                                .andThen(Completable.defer(() -> processRecord(messageAdapter, consumerRecord,
                                        offsetTracker)
                                        .doOnComplete(() ->
                                                offsetTracker.setMessageAdapterOnMessageTracker(consumerRecord,
                                                        messageAdapter))
                                .doOnComplete(() -> messageAdapter.getMessageLogger()
                                        .info("Successfully processed and committed message to kafka "
                                                + "with s3 object id: {}", messageAdapter.getS3ObjectId()))
                                .onErrorResumeNext(err -> {
                                    messageAdapter.setErrorMessageState();
                                    offsetTracker.setMessageAdapterOnMessageTracker(consumerRecord, messageAdapter);
                                    if (MPFErrorHandlingUtil.isS3ThrottlingException(err)) {
                                        return Completable.error(err);
                                    }
                                    messageAdapter.getMessageLogger().error("Failed to process message."
                                            + " Something went wrong, committing the message with exception", err);
                                    // TODO For notification handlers, only retry those failed ones
                                    return Completable.complete();
                                }).andThen(Completable.defer(() -> wrapInMetricsCompletable(offsetTracker
                                        .postMessageProcessing(consumerRecord), "message.post.process")))));
                    }
                }))
        .onErrorResumeNext(err -> {
            messageAdapter.setErrorMessageState();
            offsetTracker.setMessageAdapterOnMessageTracker(consumerRecord, messageAdapter);
            if (MPFErrorHandlingUtil.isS3ThrottlingException(err)) {
                messageAdapter.getMessageLogger().error("S3 rate-limiting exception encountered for message with key "
                                + messageAdapter.getS3ObjectId() + ", publishing message to SQS to backoff and retry",
                        err);
                return Completable.error(err);
            }
            messageAdapter.getMessageLogger().error("Error occurred while processing message. "
                    + "Committing message with exception.", err);
            mpfMetricRegistry.getFailureCounter("message.post.process.failure.counter",
                    err).increment(1);
            long time = sample.get().stop(mpfMetricRegistry
                    .getTimer("message.post.process.failure"));
            mpfMetricRegistry.getFailureTimer("message.post.process", err)
                    .record(time, TimeUnit.NANOSECONDS);
            return offsetTracker.setHandlers(consumerRecord, Map.of())
                    .flatMapCompletable(procAndPayload ->
                            wrapInMetricsCompletable(offsetTracker
                                            .postMessageProcessing(consumerRecord, true),
                                    "message.post.process"));
        })
        .observeOn(Schedulers.io());
    }

    /**
     * Process the incoming kafka consumer message. Sends the message to all relevant processors,
     * uploads the message to s3, creates the kafka message to be saved in kafka. Either the Kafka Producer
     * or Kafka Consumer will commit the message.
     *
     * @param messageAdapter message adapter
     * @param consumerRecord incoming kafka consumer message.
     * @return Completable
     */
    private Completable processRecord(MessageAdapter messageAdapter,
                                          KafkaConsumerRecord<String, String> consumerRecord,
                                          OffsetTracker offsetTracker) {
        Timer.Sample sample = Timer.start();
        // Clone the input message for processing.
        // If any error happens later, the original message will be put to the configured dead letter queue
        return Single.fromCallable(messageAdapter::cloneMessage)
                .flatMap(payload -> getMessageProcessors(messageAdapter, payload, false))
                .flatMap(map -> {
                    if (offsetTracker != null) {
                        return offsetTracker.setHandlers(consumerRecord, map);
                    }
                    return Single.just(map);
                })
                .flatMapObservable(map -> Observable.fromIterable(map.entrySet()))
                .map(processorPair -> Pair.of(processorPair, (Throwable) null))
                .onErrorReturn(err -> Pair.of(null, err))
                .flatMapSingle(processorErrorPair -> {
                    if (Objects.nonNull(processorErrorPair.getLeft())) {
                        Map.Entry<TLMessageProcessor, MPFPayloadBase> processorPair = processorErrorPair.getLeft();
                        return messageAdapter.processMessage(processorPair.getValue(), processorPair.getKey())
                                .doOnError(err -> setMessageServiceIfNeeded(messageAdapter, processorPair.getKey()));
                    } else {
                        return handlePreOrPostMessageProcessingError(messageAdapter, processorErrorPair.getRight());
                    }
                })
                .map(result -> {
                    Optional.ofNullable(successCounters.get(messageAdapter.getMessageClass()))
                            .ifPresent(Counter::increment);
                    return result;
                })
                .onErrorResumeNext(err -> {
                    return updateAndReturnMessageForError(messageAdapter, err, sample);
                }).flatMapCompletable(messages -> uploadAndPublishMessages(messageAdapter, messages, consumerRecord,
                        true, sample));
    }

    /**
     * Increment failure metrics and call adapter to prepare message for the DLQ.
     *
     * @param messageAdapter    Message Adapter
     * @param err               Encountered error
     * @param sample            Timer Sample
     * @return  List of MPFPayloadBase
     */
    private Observable<List<MPFPayloadBase>> updateAndReturnMessageForError(MessageAdapter messageAdapter,
                                                                            Throwable err, Timer.Sample sample) {
        Optional.ofNullable(errorCounters.get(messageAdapter.getMessageClass()))
                .ifPresent(Counter::increment);
        // If exception happened, mark the message with error message type and return message to send to DLQ
        messageAdapter.getMessageLogger().error("Marking message failed", err);
        mpfMetricRegistry.getFailureCounter("message.process.consumer.record.failure.counter",
                err).increment(1);
        long time = sample.stop(mpfMetricRegistry
                .getTimer("message.process.consumer.record.failure"));
        mpfMetricRegistry.getFailureTimer("message.process.consumer.record.failure", err)
                .record(time, TimeUnit.NANOSECONDS);
        if (MPFErrorHandlingUtil.isS3ThrottlingException(err)) {
            return Observable.error(err);
        }
        return messageAdapter.updateAndReturnMessageForError(err, config).map(List::of).toObservable();
    }

    /**
     * Upload outgoing messages to s3 and publish them to kafka. Handle errors encountered during this process.
     *
     * @param adapter           Message Adapter
     * @param messages          List of messages to publish
     * @param consumerRecord    ConsumerRecord of message that its processing lead to publishing
     * @param isFirstCall       Indicate if this is the first call to this method. If it is, handle the encountered
     *                          error, else return it
     * @param sample            Timer sample
     * @return Completable
     */
    private Completable uploadAndPublishMessages(MessageAdapter adapter, List<MPFPayloadBase> messages,
                                                 KafkaConsumerRecord<String, String> consumerRecord,
                                                 boolean isFirstCall, Timer.Sample sample) {
        return adapter.uploadMessagesToS3(messages)
                .flatMap(kafkaMessageList -> adapter.createKafkaMessages(kafkaMessageList, config))
                .doOnSuccess(x -> System.out.println("Success"))
                .flatMapCompletable(outboundKafkaList -> processOutgoingMessages(adapter, outboundKafkaList,
                        consumerRecord))
                .onErrorResumeNext(err -> {
                    if (isFirstCall) {
                        return handlePreOrPostMessageProcessingError(adapter, err)
                                .onErrorResumeNext(error -> updateAndReturnMessageForError(adapter, error, sample)
                                        .singleOrError())
                                .flatMapCompletable(errorMsgs -> uploadAndPublishMessages(adapter, errorMsgs,
                                        consumerRecord, false, sample));
                    } else {
                        return Completable.error(err);
                    }
                });
    }

    /**
     * Set the message service on the message in error if it is not present. This is needed for DLQ indexing.
     *
     * @param messageAdapter    MessageAdapter
     * @param processor         TLMessageProcessor
     */
    private void setMessageServiceIfNeeded(MessageAdapter messageAdapter, TLMessageProcessor processor) {
        Message message = (Message) messageAdapter.getMessage();
        if (Objects.isNull(message.getMessageService())) {
            message.setMessageService(processor.getMessageService());
        }
    }

    /**
     * Handle any errors that occur before processMessage is called on the Processor.
     *
     * @param messageAdapter Adapter for failed message
     * @param error Encountered error
     * @return Single list of messages
     */
    private Single<List<MPFPayloadBase>> handlePreOrPostMessageProcessingError(MessageAdapter messageAdapter,
                                                                               Throwable error) {
        messageAdapter.getMessageLogger().error("Error encountered in pre or post message processing", error);
        Message message = (Message) messageAdapter.getMessage();
        MPFIntermediateMessageV2 messageV2 = new MPFIntermediateMessageV2(message)
                .withContextLogger(messageAdapter.getMessageLogger())
                .withMessageStateHolder(messageAdapter.getMessageStateToUpdate());

        return MPFErrorHandlingUtil.handleMessageError(messageV2, message.getStack(),
                messageAdapter.getModuleContext(), true, error, messageAdapter.getMpfS3Helper())
                .doOnSuccess(x -> messageAdapter.setErrorMessageState());
    }

    /**
     * Processes the outgoing messages. Checks for an error and returns Single(true)
     * to trigger kafka commit at the consumer record. If no error is found, calls
     * handleKafkaTransaction on the producer. Returns Single(false) if producer
     * commits the message to kafka.
     *
     * @param messageAdapter message adapter
     * @param outputMessages list of triples of topic names and kafka json messages and message type.
     *                       message type will be used to check for an error message.
     * @param consumerRecord input kafka consumer record
     * @return Completable
     */
    private Completable processOutgoingMessages(MessageAdapter messageAdapter,
                                                    List<KafkaOutboundMessageWrapper> outputMessages,
                                                    KafkaConsumerRecord<String, String> consumerRecord) {
        if (outputMessages.isEmpty()) {
            messageAdapter.getMessageLogger().debug("outputMessages is empty.");
            return Completable.complete();
        } else {
            //Only need to check the first message type because if there is an error there
            //will only be one message in the list.
            String messageType = messageAdapter.getMessageType();
            if (MPFErrorHandlingUtil.isErrorMessageType(messageType, appName)
                    && StringUtils.isEmpty(outputMessages.get(0).getTopicName())) {
                messageAdapter.getMessageLogger()
                        .warn("No dead letter has been configured, the message will be just committed");
                return Completable.complete();
            }
        }
        return MPFKafkaProducer.getInstance()
                .publishKafkaMessages(outputMessages, consumerRecord, messageAdapter.getMessageLogger());
    }

    /**
     * Determines if a message needs to be skipped. If it does, sets the value on the
     * message adapter to be checked later. A message would need to be skipped if the
     * destination message service does not exist for the incoming message. This should
     * never happen but is a catch-all in case a message is sent with an incorrect destination.
     *
     * @param messageAdapter message adapter
     * @param transactionRuntimeServicesArray string of message services array for transacton workflows
     */
    private void checkIfNeedToBeSkipped(MessageAdapter messageAdapter, String transactionRuntimeServicesArray) {
        String messageService = messageAdapter.getMessageService();
        TLMessageHandlerRegistry messageHandlerRegistry = getMessageHandlerRegistry();
        MPFMessageClass messageClass = messageAdapter.getMessageClass();
        // If destination message service doesn't exist, skip the message.
        if (MPFMessageClass.TRANSACTION_REQUEST.equals(messageClass)
                || (MPFMessageClass.TRANSACTION_RESPONSE.equals(messageClass)
                && !messageAdapter.hasCompletedTransactionWorkflow())) {
            if (!StringUtils.contains(transactionRuntimeServicesArray, messageService)) {
                messageAdapter.getMessageLogger().info("Message flow service, {}, not associated to application.",
                        messageService);
                messageAdapter.setSkipMessage(true);
            }
        } else if (!StringUtils.isEmpty(messageService)
                && !messageHandlerRegistry.getDeciderHandlers().doesMessageServiceExist(messageService)
                && !messageHandlerRegistry.getActivityHandlers().doesMessageServiceExist(messageService)) {
            messageAdapter.getMessageLogger()
                    .info("No message service found for request/response with service name: " + messageService);
            messageAdapter.getMessageLogger()
                    .debug(() -> "Available decider message services: " + messageHandlerRegistry
                            .getDeciderHandlers().getAllMessageServices().stream()
                            .map(Object::toString).collect(Collectors.joining(", ")));
            messageAdapter.getMessageLogger()
                    .debug(() -> "Available activity message services: " + messageHandlerRegistry
                            .getActivityHandlers().getAllMessageServices().stream()
                            .map(Object::toString).collect(Collectors.joining(", ")));
            messageAdapter.setSkipMessage(true);
        }
        if (MPFMessageClass.FACT.equals(messageClass) && StringUtils.isEmpty(messageService)) {
            Set<String> messageServices = messageHandlerRegistry.getNotificationHandlers()
                    .getNotificationMessageServicesForMessageType(messageAdapter.getMessageType());
            if (messageServices.isEmpty()) {
                messageAdapter.getMessageLogger().info(() -> "Fact has no message service defined for messageType: "
                        + messageAdapter.getMessageType());
                messageAdapter.setSkipMessage(true);
                messageAdapter.getMessageLogger()
                        .debug(() -> "Available fact message services: " + messageHandlerRegistry
                                .getNotificationHandlers().getAllMessageServices().stream()
                                .map(Object::toString).collect(Collectors.joining(", ")));
            }
        }
    }

    /**
     * Fetches the message handler FQN's.
     *
     * @param messageAdapter    message adapter
     * @param useLegacyRoutes   true if route lookup should use legacy table only.
     *                          false if new table is checked and then legacy if error occurs.
     * @return map of messageHandlerFQN and ownerId
     */
    private Single<Map<String, String>> getMessageHandlerFQNs(MessageAdapter messageAdapter, boolean useLegacyRoutes) {
        MPFMessageClass messageClass = messageAdapter.getMessageClass();
        Set<String> messageServices;
        if (isTransactionWorkflowClass(messageClass) && !messageAdapter.hasCompletedTransactionWorkflow()) {
            return includePrefixForFqnForTransactionWorkflow(messageAdapter)
                    .flatMap(pair -> {
                        Map<String, String> map = Maps.newHashMap();
                        map.put(pair.getLeft(), pair.getRight());
                        return Single.just(map);
                    });
        } else if (messageClass != MPFMessageClass.ERROR_RESPONSE) {
            // Means this is pub sub for fact
            if (MPFMessageClass.FACT.equals(messageClass) && messageAdapter.getMessageService() == null) {
                messageServices = getMessageHandlerRegistry().getNotificationHandlers()
                        .getNotificationMessageServicesForMessageType(messageAdapter.getMessageType());
            } else {
                // For facts, it could also have a destination service if it's a retry instead of the first time publish
                messageServices = Optional.ofNullable(messageAdapter.getMessageService())
                        .map(Set::of)
                        .orElseGet(Set::of);
            }
            return Observable.fromIterable(messageServices)
                    .flatMapSingle(messageService -> includePrefixForFQN(messageAdapter, messageService,
                            useLegacyRoutes))
                    .toMap(Pair::getLeft, Pair::getRight);
        } else {
            //Is Error Message Response
            return includePrefixForFQNForErrorMessage(messageAdapter, useLegacyRoutes)
                    .flatMap(pair -> {
                        Map<String, String> map = Maps.newHashMap();
                        map.put(pair.getLeft(), pair.getRight());
                        return Single.just(map);
                    });
        }
    }

    /**
     * Collects the message processors. Creates a list of message payload and message processor pairs.
     * The payload will be paired with its corresponding processor.
     *
     * @param messageAdapter    message adapter
     * @param mpfPayload        incoming message payload
     * @param useLegacyRouting  true if route lookup should use legacy table only.
     *                          false if new table is checked and then legacy if error occurs.
     * @return list of pairs of message payload and message processor
     */
    private Single<Map<TLMessageProcessor, MPFPayloadBase>> getMessageProcessors(
            MessageAdapter messageAdapter, MPFPayloadBase mpfPayload, boolean useLegacyRouting) {
        return Single.just(mpfPayload)
                .flatMap(messageInternal -> {
                    MPFMessageClass messageClass = messageAdapter.getMessageClass();
                    return getMessageHandlerFQNs(messageAdapter, useLegacyRouting)
                            .flatMap(msgHandlerFQNs -> {
                                TLMessageHandlersRepo repository;
                                TLMessageHandlerRegistry messageHandlerRegistry = getMessageHandlerRegistry();
                                switch (messageClass) {
                                    case FACT:
                                        repository = messageHandlerRegistry.getNotificationHandlers();
                                        break;
                                    case ACTIVITY_REQUEST:
                                        repository = messageHandlerRegistry.getActivityHandlers();
                                        break;
                                    case ACTIVITY_RESPONSE:
                                    case DECIDER_REQUEST:
                                    case DECIDER_RESPONSE:
                                        repository = messageHandlerRegistry.getDeciderHandlers();
                                        break;
                                    case TRANSACTION_REQUEST:
                                        repository = messageHandlerRegistry.getTransactionWorkflowHandlers();
                                        break;
                                    case TRANSACTION_RESPONSE:
                                        if (messageAdapter.hasCompletedTransactionWorkflow()) {
                                            repository = messageHandlerRegistry.getDeciderHandlers();
                                        } else {
                                            repository = messageHandlerRegistry.getTransactionWorkflowHandlers();
                                        }
                                        break;
                                    case ERROR_RESPONSE:
                                        repository = messageHandlerRegistry.getErrorHandlers();
                                        break;
                                    default:
                                        String errMsg = "Invalid message class: " + messageClass;
                                        return Single.error(new MPFInternalServerErrorException(errMsg));
                                }

                                return getMessageProcessorsFromRepo(messageAdapter, msgHandlerFQNs, repository,
                                        messageAdapter.getMessageType())
                                        .map(processorList -> processorList.entrySet().stream()
                                                .collect(Collectors.toMap(Map.Entry::getKey,
                                                        entrySet -> messageAdapter.cloneMessage()
                                                                .withOwnerId(entrySet.getValue()))
                                                ));
                            }).onErrorResumeNext(err -> {
                                // Check legacy route if no handler is found for current route.
                                if (err instanceof NotFoundException && !useLegacyRouting) {
                                    messageAdapter.getMessageLogger().warn("Handler not found for "
                                            + "handler FQN, Checking routes from legacy table");
                                    return getMessageProcessors(messageAdapter, mpfPayload, true);
                                }
                                return Single.error(err);
                            });
                });
    }

    /**
     * Gets the message processor from the message handler repo based on the FQN.
     * Returns the list of pairs of owner ids with the corresponding message processor.
     *
     * @param messageAdapter      message adapter
     * @param messageHandlerFQNs  list of pairs of owner ID and message handler FQN's
     * @param messageHandlersRepo message handler repo containing all message processors
     * @param messageType         input message type
     * @return map of message processors and ownerId
     */
    private Single<Map<TLMessageProcessor, String>> getMessageProcessorsFromRepo(
            MessageAdapter messageAdapter, Map<String, String> messageHandlerFQNs,
            TLMessageHandlersRepo messageHandlersRepo, String messageType) {
        return Observable.fromIterable(messageHandlerFQNs.entrySet())
                .map(messageHandlerFQN -> {
                    messageAdapter.getMessageLogger().debug("Looking up message processor for FQN {}",
                            messageHandlerFQN.getKey());
                    Optional<TLMessageProcessor> messageProcessorOptional =
                            messageHandlersRepo.getMessageHandler(messageHandlerFQN.getKey());
                    if (messageProcessorOptional.isEmpty()) {
                        if (messageHandlersRepo instanceof TLDeciderHandlersRepo) {
                            messageAdapter.getMessageLogger().debug("Lookup default decider for {}",
                                    messageHandlerFQN);
                            // look up if there is a default decider
                            String defaultDeciderFQN = messageHandlerFQN.getKey()
                                    .replace(messageType, DEFAULT_DECIDER_MESSAGE_TYPE);
                            messageProcessorOptional = messageHandlersRepo.getMessageHandler(defaultDeciderFQN);
                        } else if (messageHandlersRepo instanceof TLErrorHandlersRepo) {
                            messageAdapter.getMessageLogger().debug("Lookup default error handler for {}",
                                    messageHandlerFQN);
                            String defaultErrorHandlerFqn = messageHandlerFQN.getKey()
                                    .replace(messageAdapter.getMessageService(), DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE);
                            messageProcessorOptional = messageHandlersRepo.getMessageHandler(defaultErrorHandlerFqn);
                        } else if (messageHandlersRepo instanceof TLTransactionWorkflowHandlersRepo) {
                            // look up if there is a transaction workflow handler
                            // (main goes to *, sub goes to specific service)
                            String serviceReplacement = MPFMessageClass.TRANSACTION_REQUEST.equals(
                                    messageAdapter.getMessageClass()) && StringUtils.equals(
                                            MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE, messageAdapter.getMessageType())
                                    ? TRANSACTION_WORKFLOW_MESSAGE_SERVICE : DEFAULT_TRANSACTION_SERVICE;
                            String mfRuntimeDeciderFQN = messageHandlerFQN.getKey()
                                    .replace(messageAdapter.getMessageService(), serviceReplacement)
                                    .replace(messageType, MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE);
                            messageProcessorOptional = messageHandlersRepo.getMessageHandler(mfRuntimeDeciderFQN);
                        }
                    }
                    if (messageProcessorOptional.isEmpty()) {
                        String log = "Message handler " + messageHandlerFQN
                                + " not found, is the message intended for this app?";
                        messageAdapter.getMessageLogger().info(log);
                        throw new NotFoundException(log);
                    }
                    return Pair.of(messageProcessorOptional, messageHandlerFQN.getValue());
                })
                .filter(processor -> processor.getLeft().isPresent())
                .map(pair -> Pair.of(pair.getLeft().get(), pair.getRight()))
                .toMap(Pair::getLeft, Pair::getRight);
    }

    /**
     * Creates the FQN with the prefix.
     *
     * @param messageAdapter     message adapter
     * @param messageServiceName message service name
     * @param useLegacyRoutes    true if route lookup should use legacy table only.
     *                           false if new table is checked and then legacy if error occurs.
     * @return pair of message handler FQN (with the prefix) and owner id
     */
    private Single<Pair<String, String>> includePrefixForFQN(MessageAdapter messageAdapter,
                                                             String messageServiceName, boolean useLegacyRoutes) {
        String messageType = messageAdapter.getMessageType();
        String owner = messageAdapter.getContextualOwner();

        if (PropertiesUtils.disableRouting()) {
            return Single.just(Pair.of(StringUtils.joinWith(COLON_DELIMITER, messageServiceName, messageType), owner));
        }

        return useLegacyRoutes ? prefixLookupManager.getMsgHandlerPrefixLegacy(appName, owner, messageServiceName,
                        messageType, messageAdapter.getMessageClass())
                .map(pair -> Pair.of(pair.getLeft() + StringUtils.joinWith(COLON_DELIMITER, messageServiceName,
                        messageType), pair.getRight()))
                : prefixLookupManager.getMsgHandlerPrefix(appName, owner, messageServiceName, messageType,
                        messageAdapter.getMessageClass())
                .map(pair -> Pair.of(pair.getLeft() + StringUtils.joinWith(COLON_DELIMITER, messageServiceName,
                        messageType), pair.getRight()));
    }

    /**
     * Gets the prefix for a message flow handler.
     *
     * @param messageAdapter message adapter
     * @return pair of message handler FQN (with the prefix) and owner id
     */
    protected Single<Pair<String, String>> includePrefixForFqnForTransactionWorkflow(MessageAdapter messageAdapter) {
        String owner = messageAdapter.getContextualOwner();
        String messageType = messageAdapter.getMessageType();
        String messageService = messageAdapter.getMessageService();
        return PropertiesUtils.disableRouting()
                ? Single.just(Pair.of(StringUtils.joinWith(COLON_DELIMITER, messageService, messageType), owner))
                : Single.just(Pair.of(pipelineManager.getModuleContext().getMessageHandlerPrefix()
                + StringUtils.joinWith(COLON_DELIMITER, messageService, messageType), owner));
    }

    /**
     * Creates the FQN with the prefix.
     *
     * @param messageAdapter    message adapter
     * @param useLegacyRoutes   true if route lookup should use legacy table only.
     *                          false if new table is checked and then legacy if error occurs.
     * @return pair of message handler FQN (with the prefix) and owner id
     */
    private Single<Pair<String, String>> includePrefixForFQNForErrorMessage(MessageAdapter messageAdapter,
                                                                            boolean useLegacyRoutes) {
        String owner = messageAdapter.getContextualOwner();

        if (PropertiesUtils.disableRouting()) {
            return Single.just(Pair.of(messageAdapter.getMessageService(), owner));
        }

        return useLegacyRoutes ? prefixLookupManager.getErrorMsgHandlerPrefixLegacy(appName, owner,
                messageAdapter.getMessageService(), pipelineManager.getModuleContext().getPrefix(),
                        messageAdapter.getDefaultMessageHandlerOwner())
                .map(pair -> Pair.of(pair.getLeft() + StringUtils.joinWith(COLON_DELIMITER,
                        messageAdapter.getMessageService()), pair.getRight()))
                : prefixLookupManager.getErrorMsgHandlerPrefix(appName, owner, messageAdapter.getMessageService(),
                        pipelineManager.getModuleContext().getPrefix(), messageAdapter.getDefaultMessageHandlerOwner())
                .map(pair -> Pair.of(pair.getLeft() + StringUtils.joinWith(COLON_DELIMITER,
                        messageAdapter.getMessageService()), pair.getRight()));

    }

    private void updateRecordWithMessageId(MessageAdapter messageAdapter,
                                                             KafkaConsumerRecord<String, String> consumerRecord,
                                                             OffsetTracker offsetTracker) {
        getMessageProcessingIdTypePair(messageAdapter)
                .ifPresent(messageProcessingIdTypePair ->
                        offsetTracker.updateRecordWithMessageId(consumerRecord, messageProcessingIdTypePair));

    }

    private Optional<Pair<String, String>> getMessageProcessingIdTypePair(MessageAdapter messageAdapter) {
        if (messageAdapter.getMessage() instanceof Message) {
            var message = (Message) messageAdapter.getMessage();
            return Optional.of(Pair.of(message.getMessageProcessingId(), message.getMessageType()));
        }
        return Optional.empty();
    }

    /**
     * Checks redis for transaction workflow message services connected to application.
     *
     * @param redisClient - redis client
     * @param applicationName - application name
     * @param logger - logger
     * @return String of message services array
     */
    private Single<String> getApplicationHaveTransactionRuntimeService(RedisClient redisClient, String applicationName,
                                                                       ContextLogger logger) {
        logger.debug("Checking message services for " + applicationName);
        return redisClient.rxGetHashFieldValue("GLOBAL_MESSAGE_FLOW_SERVICES", applicationName)
                .onErrorResumeNext(err -> {
                    if (!(err instanceof KeyNotFoundException)) {
                        logger.error("Error encountered retrieving transaction workflow services from redis "
                                + "for application: " + applicationName, err);
                    }
                    return Single.just("");
                });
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
                            recordTimerMetricData(metric, sample, ex);
                        })).observeOn(Schedulers.io());
    }
}
