/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.controller;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV1;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadInterface;
import com.tracelink.dnp.sdk.mpf.repo.TLDeciderHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlersRepo;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import io.micrometer.core.instrument.Counter;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;

/**
 * Created by alyman on 27Oct2021
 */
public class MPFController {
    private ModuleContext moduleContext;
    private final ContextLogger contextLogger;
    private ContextLogger messageLogger;
    private final MPFS3Helper mpfs3Helper;
    private final PrefixLookupManagerVertex prefixLookupManager;
    private final TLMessageHandlerRegistry messageHandlerRegistry;
    private final MPFContextReqsCarrier contextReqs;
    private static MPFController controllerInstance;
    private static volatile boolean initialized = false;
    private final Vertx vertx;
    private static MessageAdapter messageAdapter;
    private final MPFKafkaConfig config;

    private final Map<MPFMessageClass, Counter> successCounters = new HashMap<>();
    private final Map<MPFMessageClass, Counter> errorCounters = new HashMap<>();
    private final Map<MPFMessageClass, Counter> skipCounters = new HashMap<>();

    public static synchronized void init(Vertx vertx, ModuleContext moduleContext, MPFContextReqsCarrier contextReqs,
                                  TLMessageHandlerRegistry messageHandlerRegistry, MPFKafkaConfig config) {
        if (!initialized) {
            controllerInstance = new MPFController(vertx, moduleContext, contextReqs, messageHandlerRegistry, config);
            initialized = true;
        }
        MPFKafkaProducer.init(vertx, moduleContext, config);
    }

    public static MPFController getInstance() {
        if (!initialized) {
            throw new IllegalStateException("MPFController not initialized");
        }
        return controllerInstance;

    }

    private MPFController(Vertx vertx, ModuleContext moduleContext, MPFContextReqsCarrier contextReqs,
                          TLMessageHandlerRegistry messageHandlerRegistry, MPFKafkaConfig config) {
        this.moduleContext = moduleContext;
        this.contextLogger = MessageUtils.createContextLogger(moduleContext, this.getClass().getName());
        this.mpfs3Helper = new MPFS3HelperImpl(contextLogger, moduleContext, vertx);
        this.prefixLookupManager = contextReqs.getPrefixLookupManager();
        this.messageHandlerRegistry = messageHandlerRegistry;
        this.contextReqs = contextReqs;
        this.vertx = vertx;
        this.config = config;

        buildConsumerMetrics();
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

    public Single<Boolean> processConsumerRecord(KafkaConsumerRecord<String, String> consumerRecord) {
        return Try.ofNullable(consumerRecord.value())
                .map(this::decodeInputKafkaMessage)
                .toSingle().flatMap(messageAdapter -> messageAdapter)
                .flatMap(MessageAdapter::captureKafkaThrottleMetric)
                .observeOn(Schedulers.io())
                .map(this::checkIfNeedToBeSkipped)
                .flatMap(messageAdapter -> {
                    if (messageAdapter.skipMessage()) {
                        // skip the record
                        Optional.ofNullable(skipCounters.get(messageAdapter.getMessageClass())).ifPresent(Counter::increment);
                        messageLogger.debug(() -> "Message being skipped with object id: {}"
                                + messageAdapter.getS3ObjectId());

                        return Single.just(true).doOnSuccess(ign ->
                                messageLogger.info("Skipping message. Successfully committed message to kafka with "
                                        + "s3 object id: {}", messageAdapter.getS3ObjectId()));
                    } else {
                        messageAdapter.setConsumedTime();
                        return processRecord(consumerRecord)
                                .doOnSuccess(ign -> messageLogger.info("Successfully processed and committed message"
                                                + " to kafka with s3 object id: {}",
                                        messageAdapter.getS3ObjectId()));
                    }
                })
                .onErrorResumeNext(err -> {
                    messageLogger.error("Failed to process message. Something went wrong, "
                            + "committing the message with exception", err);
                    // TODO For notification handlers, only retry those failed ones
                    return Single.just(true);
                })
                .observeOn(Schedulers.io());
    }

    /**
     * Process the incoming kafka consumer message. Sends the message to all relevant processors,
     * uploads the message to s3, creates the kafka message to
     *
     * @param consumerRecord incoming kafka consumer message.
     * @return Single(true) if consumer has to commit the message to kafka.
     *          Single(false) if the producer committed the message to kafka.
     */
    private Single<Boolean> processRecord(KafkaConsumerRecord<String, String> consumerRecord) {
        // Clone the input message for processing,
        // if any error happens later, the original inputMessageInternal will be put to
        // the configured dead letter queue
        return Single.fromObservable(Single.fromCallable(messageAdapter::cloneMessage)
                .flatMap(this::getMessageProcessors)
                .flatMapObservable(Observable::fromIterable)
                .flatMapSingle(processorPair -> messageAdapter
                        .processMessage(processorPair.getLeft(), processorPair.getRight()))
                .map(result -> {
                    Optional.ofNullable(successCounters.get(messageAdapter.getMessageClass()))
                            .ifPresent(Counter::increment);
                    return result;
                })
                .onErrorResumeNext(err -> {
                    Optional.ofNullable(errorCounters.get(messageAdapter.getMessageClass()))
                            .ifPresent(Counter::increment);

                    // If exception happened, mark the message with error message type
                    messageLogger.error("Marking message failed", err);
                    MPFPayloadInterface errMessage = messageAdapter.getMessage();
                    messageAdapter.setInputMessageTypeForError(
                            MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName()));

                    return Observable.just(List.of(errMessage));
                })
                .flatMapSingle(messageAdapter::uploadTos3)
                .flatMapSingle(kafkaMessageList -> messageAdapter.createMpfKafkaMessage(kafkaMessageList, config))
                .flatMapSingle(kafkaInternalList -> processOutgoingMessages(kafkaInternalList, consumerRecord)));
    }

    /**
     * Processes the outgoing messages. Checks for an error and returns Single(true)
     * to trigger kafka commit at the consumer record. If no error is found, calls
     * handleKafkaTransaction on the producer. Returns Single(false) if producer
     * commits the message to kafka.
     *
     * @param outputMessages list of triples of topic names and kafka json messages and message type.
     *                       message type will be used to check for an error message.
     * @param consumerRecord input kafka consumer record
     * @return Single(true) if consumer has to commit the message to kafka.
     *          Single(false) if the producer committed the message to kafka.
     */
    private Single<Boolean> processOutgoingMessages(List<Triple<String, String, String>> outputMessages,
                                                    KafkaConsumerRecord<String, String> consumerRecord) {
        if (outputMessages.isEmpty()) {
            messageLogger.debug("outputMessages is empty.");
            return Single.just(true);
        } else {
            //Only need to check the first message type because if there is an error there
            //will only be one message in the list.
            String messageType = outputMessages.get(0).getRight();
            if (MPFErrorHandlingUtil.isErrorMessageType(messageType, moduleContext.getAppName()) && StringUtils
                    .isEmpty(config.getDeadletterQueueTopicName())) {
                messageLogger.warn("No dead letter has been configured, the message will be just committed");
                return Single.just(true);
            }
        }

        return Observable.fromIterable(outputMessages)
                .map(triple -> Pair.of(triple.getLeft(), triple.getMiddle())).toList()
                .flatMap(pair -> MPFKafkaProducer.getInstance()
                .handleKafkaTransaction(pair, consumerRecord, messageLogger));
    }

    private MessageAdapter checkIfNeedToBeSkipped(MessageAdapter messageAdapter) {
        String messageService = messageAdapter.getDestinationMessageService();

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
            messageAdapter.setSkipMessage(true);
        }
        MPFMessageClass messageClass = messageAdapter.getMessageClass();
        if (MPFMessageClass.FACT.equals(messageClass) && StringUtils.isEmpty(messageService)) {
            Set<String> messageServices = messageHandlerRegistry.getNotificationHandlers()
                    .getNotificationMessageServicesForMessageType(messageAdapter.getInputMessageType());
            if (messageServices.isEmpty()) {
                messageLogger.info(() -> "Fact has no message service defined for messageType: "
                        + messageAdapter.getInputMessageType());
                messageAdapter.setSkipMessage(true);
                messageLogger.debug(() -> "Available fact message services: " + messageHandlerRegistry
                        .getNotificationHandlers().getAllMessageServices().stream()
                        .map(Object::toString).collect(Collectors.joining(", ")));
            }
        }
        return messageAdapter;
    }

    private Single<MessageAdapter> decodeInputKafkaMessage(String recordValue) {
        contextLogger.debug(() -> "Kafka message is " + MessageUtils.censorAuthZToken(recordValue));
        return Json.decodeValue(recordValue, MPFKafkaMessageInternal.class).toSingle()
                .map(decodedMessage -> messageAdapter = new MessageAdapterV1(vertx, decodedMessage, moduleContext,
                        contextLogger, contextReqs))
                .map(test -> {
                    messageAdapter.init();
                    messageLogger = messageAdapter.getMessageLogger();
                    return messageAdapter;
                });
    }

    public Single<List<Pair<String, String>>> getMessageHandlerFQNs(MPFPayloadInterface mpfPayloadInterface) {
        MPFMessageClass messageClass = messageAdapter.getMessageClass();
        Set<String> messageServices;
        // Means this is pub sub for fact
        if (MPFMessageClass.FACT.equals(messageClass) && messageAdapter.getDestinationMessageService() == null) {
            messageServices = messageHandlerRegistry.getNotificationHandlers()
                    .getNotificationMessageServicesForMessageType(messageAdapter.getInputMessageType());
        } else {
            // For facts, it could also have a destination service if it's a retry instead of the first time publish
            messageServices = Set.of(messageAdapter.getDestinationMessageService());
        }

        return Observable.fromIterable(messageServices)
                .flatMapSingle(this::includePrefixForFQN)
                .toList();
    }

    private Single<List<Pair<MPFPayloadInterface, TLMessageProcessor>>> getMessageProcessors(
            MPFPayloadInterface mpfPayload) {
        return Single.just(mpfPayload)
                .flatMap(messageInternal -> {

                    MPFMessageClass messageClass = messageAdapter.getMessageClass();

                    return getMessageHandlerFQNs(mpfPayload)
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
                                        msgHandlerFQNs, repository,
                                        messageAdapter.getInputMessageType())
                                        .map(processorList -> processorList.stream()
                                                .map(pair -> Pair.of(messageAdapter.cloneMessage()
                                                                .withOwnerId(msgHandlerFQNs.get(0).getLeft()),
                                                        pair.getRight())).collect(Collectors.toList()));
                            });
                });
    }

    private static final String DEFAULT_DECIDER_MESSAGE_TYPE = "*";

    private Single<List<Pair<String, TLMessageProcessor>>> getMessageProcessorsFromRepo(List<Pair<String, String>> messageHandlerFQNs,
                                                                          TLMessageHandlersRepo messageHandlersRepo,
                                                                          String messageType) {
        return Observable.fromIterable(messageHandlerFQNs)
                .map(messageHandlerFQN -> {
                    Optional<TLMessageProcessor> messageProcessorOptional =
                            messageHandlersRepo.getMessageHandler(messageHandlerFQN.getRight());
                    if (messageProcessorOptional.isEmpty()) {
                        if (messageHandlersRepo instanceof TLDeciderHandlersRepo) {
                            messageLogger.debug("Lookup default decider for {}", messageHandlerFQN);
                            // look up if there is a default decider
                            String defaultDeciderFQN = messageHandlerFQN.getRight()
                                    .replace(messageType, DEFAULT_DECIDER_MESSAGE_TYPE);
                            messageProcessorOptional = messageHandlersRepo.getMessageHandler(defaultDeciderFQN);
                        }
                    }
                    if (messageProcessorOptional.isEmpty()) {
                        messageLogger.info("Message handler {} not found, "
                                + "the message is not for this app?", messageHandlerFQN);
                    }
                    return Pair.of(messageHandlerFQN.getLeft(), messageProcessorOptional);
                })
                .filter(processor -> processor.getRight().isPresent())
                .map(processor -> Pair.of(processor.getLeft(), processor.getRight().get()))
                .toList();
    }

    private Single<Pair<String, String>> includePrefixForFQN(
            String messageServiceName) {
        String messageType = messageAdapter.getInputMessageType();
        String appName = moduleContext.getAppName();
        String owner = messageAdapter.getContextualOwner();
        boolean isDecider = DeciderMessageUtils.isDeciderMessageClass(messageAdapter.getMessageClass());

        return PropertiesUtils.disableRouting()
                ? Single.just(
                Pair.of(owner, StringUtils.joinWith(":", messageServiceName, messageType)))
                : prefixLookupManager.getMsgHandlerPrefix(appName, owner, messageServiceName, messageType, isDecider)
                .map(pair -> Pair.of(pair.getLeft(),
                        pair.getRight() + StringUtils.joinWith(":", messageServiceName, messageType)));
    }

}
