/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.controller;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.system.mpferrorpayloadv2.Data;
import com.tracelink.dnp.pojos.system.mpferrorpayloadv2.SystemMPFErrorPayloadV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV1Impl;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.repo.TLDeciderHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLErrorHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlersRepo;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.ErrorMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.parser.Json;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Collections;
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
 * MPF Controller handles all business logic for processing messages.
 * This is a Singleton class and should be accessed by calling getInstance()
 * after calling init().
 * Created by alyman on 27Oct2021
 */
public class MPFController {
    private static final String DEFAULT_DECIDER_MESSAGE_TYPE = "*";
    private final ModuleContext moduleContext;
    private final ContextLogger contextLogger;
    private final PrefixLookupManagerVertex prefixLookupManager;
    private final TLMessageHandlerRegistry messageHandlerRegistry;
    private final MPFContextReqsCarrier contextReqs;
    private static MPFController controllerInstance;
    private static volatile boolean initialized = false;
    private final Vertx vertx;
    private final MPFKafkaConfig config;
    private final MPFS3Client mpfs3Client;

    private final Map<MPFMessageClass, Counter> successCounters = new HashMap<>();
    private final Map<MPFMessageClass, Counter> errorCounters = new HashMap<>();
    private final Map<MPFMessageClass, Counter> skipCounters = new HashMap<>();

    /**
     * Initialization for MPF controller.
     *
     * @param vertx                  vertx instance
     * @param moduleContext          module context
     * @param contextReqs            required objects for context
     * @param messageHandlerRegistry registry of all the app's message handlers
     * @param config                 kafka configuration
     * @param mpfs3Client            s3 client for mpf processing
     */
    public static synchronized void init(Vertx vertx, ModuleContext moduleContext, MPFContextReqsCarrier contextReqs,
                                         TLMessageHandlerRegistry messageHandlerRegistry, MPFKafkaConfig config,
                                         MPFS3Client mpfs3Client) {
        if (!initialized) {
            controllerInstance = new MPFController(vertx, moduleContext, contextReqs, messageHandlerRegistry, config,
                    mpfs3Client);
            MPFKafkaProducer.init(vertx, moduleContext, config);
            initialized = true;
        }
    }

    /**
     * Retrieve the instance of MPF Controller.
     * If it has not been initialized yet, throw an exception.
     *
     * @return initialized instance of MPF Controller
     */
    public static MPFController getInstance() {
        if (!initialized) {
            throw new IllegalStateException("MPFController not initialized");
        }
        return controllerInstance;
    }

    /**
     * Private constructor for creating MPF Controller.
     * Should be retrieved using getInstance() after calling init() to initialize.
     *
     * @param vertx                  vertx instance
     * @param moduleContext          module context
     * @param contextReqs            required objects for context
     * @param messageHandlerRegistry registry of all the app's message handlers
     * @param config                 kafka configuration
     * @param mpfs3Client            the mpf s3 client
     */
    private MPFController(Vertx vertx, ModuleContext moduleContext, MPFContextReqsCarrier contextReqs,
                          TLMessageHandlerRegistry messageHandlerRegistry, MPFKafkaConfig config,
                          MPFS3Client mpfs3Client) {
        this.moduleContext = moduleContext;
        this.contextLogger = MessageUtils.createContextLogger(moduleContext, this.getClass().getName());
        this.prefixLookupManager = contextReqs.getPrefixLookupManager();
        this.messageHandlerRegistry = messageHandlerRegistry;
        this.contextReqs = contextReqs;
        this.vertx = vertx;
        this.config = config;
        this.mpfs3Client = mpfs3Client;

        buildControllerMetrics();
    }

    /**
     * Builds the controller metrics objects.
     */
    private void buildControllerMetrics() {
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
     * Processes the consumer record. Top method called by MPFKafkaConsumer.
     * Decodes the input kafka message to determine the version of the incoming request,
     * captures metrics, skips the message if it needs to be skipped, sends the message
     * to all relevant processors, uploads the message to s3, creates the kafka message
     * to be saved in kafka. Either the Kafka Producer or Kafka Consumer will commit the message.
     *
     * @param consumerRecord incoming consumer record from MPFKafkaConsumer
     * @return Single(true) if consumer has to commit the message to kafka.
     *     Single(false) if the producer committed the message to kafka.
     */
    public Single<Boolean> processConsumerRecord(KafkaConsumerRecord<String, String> consumerRecord) {
        return Single.just(consumerRecord.value())
                .flatMap(this::decodeInputKafkaMessage)
                .flatMap(MessageAdapter::captureKafkaThrottleMetric)
                .observeOn(Schedulers.io())
                .map(this::checkIfNeedToBeSkipped)
                .flatMap(messageAdapter -> {
                    if (messageAdapter.shouldMessageBeSkipped()) {
                        // skip the record
                        Optional.ofNullable(skipCounters.get(messageAdapter.getMessageClass()))
                                .ifPresent(Counter::increment);
                        messageAdapter.getMessageLogger().debug(() -> "Message being skipped with object id: "
                                + messageAdapter.getS3ObjectId());

                        return Single.just(true).doOnSuccess(ign ->
                                messageAdapter.getMessageLogger().info("Skipping message. Successfully committed "
                                        + "message to kafka with s3 object id: {}", messageAdapter.getS3ObjectId()));
                    } else {
                        messageAdapter.setConsumedTime();
                        return processRecord(messageAdapter, consumerRecord)
                                .doOnSuccess(ign -> messageAdapter.getMessageLogger()
                                        .info("Successfully processed and committed message to kafka "
                                                + "with s3 object id: {}", messageAdapter.getS3ObjectId()))
                                .onErrorResumeNext(err -> {
                                    messageAdapter.getMessageLogger().error("Failed to process message."
                                            + " Something went wrong, committing the message with exception", err);
                                    // TODO For notification handlers, only retry those failed ones
                                    return Single.just(true);
                                });
                    }
                })
                .onErrorResumeNext(err -> {
                    contextLogger.error("Error occurred while processing message before reaching Adapter. "
                            + "Committing message with exception." + err);
                    return Single.just(true);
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
     * @return Single(true) if consumer has to commit the message to kafka.
     *     Single(false) if the producer committed the message to kafka.
     */
    private Single<Boolean> processRecord(MessageAdapter messageAdapter,
                                          KafkaConsumerRecord<String, String> consumerRecord) {
        // Clone the input message for processing.
        // If any error happens later, the original message will be put to the configured dead letter queue
        return Single.fromObservable(Single.fromCallable(messageAdapter::cloneMessage)
                .flatMap(payload -> getMessageProcessors(messageAdapter, payload))
                .flatMapObservable(map -> Observable.fromIterable(map.entrySet()))
                .flatMapSingle(processorPair -> messageAdapter
                            .processMessage(processorPair.getValue(), processorPair.getKey()))
                .map(result -> {
                    Optional.ofNullable(successCounters.get(messageAdapter.getMessageClass()))
                            .ifPresent(Counter::increment);
                    return result;
                })
                .onErrorResumeNext(err -> {
                    Optional.ofNullable(errorCounters.get(messageAdapter.getMessageClass()))
                            .ifPresent(Counter::increment);

                    if (null != messageAdapter.getMessage() && messageAdapter.getMessageClass().isRequest) {
                        // Error is a request and has
                        Message messageInError = (Message) messageAdapter.getMessage();
                        if (!messageInError.getStack().isEmpty()) {
                            MessageStackEntry entry = messageInError.getStack().get(messageInError.getStack().size() - 1);
                            int currentRetryCount = messageInError.getCurrentRetryCount() + 1;
                            contextLogger.info("Error encountered processing message with ID: {}",
                                    messageInError.getMessageProcessingId());
                            SystemMPFErrorPayloadV2 errorPayload = new SystemMPFErrorPayloadV2()
                                    .withData(new Data().withInitiatingMessageType(messageAdapter.getMessageType())
                                            .withInitiatingMessageService(messageAdapter.getMessageService())
                                            .withInitiatingPayload(messageInError.getPayload())
                                        .withErrorMessage(err.getMessage())
                                            .withExceptionClass(err.getClass().getCanonicalName())
                                        .withErrorCode("Err Code")
//                                        .withErrorArgs()
//                                        .withContextVariables(messageInError.getContextVariables())
//                                        .withErrorLocalizationKey(messageInError.get)
//                                        .withInitiatingStepName()
                                            .withFailedAtTime(MessageUtils.getTimeNow())
                                            .withCurrentRetryCount(currentRetryCount)
                                            .withMessageProcessingId(messageInError.getMessageProcessingId()));
                            return ErrorMessageUtils.createErrorMessage(contextLogger,
                                            entry.getMessageService(),
                                            errorPayload,
                                            messageInError.getMessageProcessingId(),
                                            messageInError.getMessageProcessingStartedTime(),
                                            messageInError.getContext().getHeaders(),
                                            Optional.empty(),//messageInError.getContext(),
                                            messageInError.getStack(),
                                            messageInError.getRetrialConfiguration(),
                                            currentRetryCount)
                                    .map(message -> (MPFPayloadBase) message)
                                    .map(List::of).toObservable();
                        } else {
                            // If exception happened, mark the message with error message type
                            messageAdapter.getMessageLogger().error("No stack entry to return error message to. "
                                    + "Marking message failed", err);
                            MPFPayloadBase errMessage = messageAdapter.getMessage();
                            messageAdapter.setMessageTypeForError(
                                    MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName()));

                            return Observable.just(List.of(errMessage));
                        }
                    } else {
                        // If exception happened, mark the message with error message type
                        messageAdapter.getMessageLogger().error("Marking message failed", err);
                        MPFPayloadBase errMessage = messageAdapter.getMessage();
                        messageAdapter.setMessageTypeForError(
                                MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getAppName()));

                        return Observable.just(List.of(errMessage));
                    }
                })
                .flatMapSingle(messageAdapter::uploadMessagesToS3)
                .flatMapSingle(kafkaMessageList -> messageAdapter.createKafkaMessages(kafkaMessageList, config))
                .flatMapSingle(outboundKafkaList -> processOutgoingMessages(messageAdapter, outboundKafkaList,
                        consumerRecord)));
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
     * @return Single(true) if consumer has to commit the message to kafka.
     *     Single(false) if the producer committed the message to kafka.
     */
    private Single<Boolean> processOutgoingMessages(MessageAdapter messageAdapter,
                                                    List<KafkaOutboundMessageWrapper> outputMessages,
                                                    KafkaConsumerRecord<String, String> consumerRecord) {
        if (outputMessages.isEmpty()) {
            messageAdapter.getMessageLogger().debug("outputMessages is empty.");
            return Single.just(true);
        } else {
            //Only need to check the first message type because if there is an error there
            //will only be one message in the list.
            String messageType = outputMessages.get(0).getMessageType();
            if (MPFErrorHandlingUtil.isErrorMessageType(messageType, moduleContext.getAppName()) && StringUtils
                    .isEmpty(config.getDeadletterQueueTopicName())) {
                messageAdapter.getMessageLogger()
                        .warn("No dead letter has been configured, the message will be just committed");
                return Single.just(true);
            }
        }

        return MPFKafkaProducer.getInstance()
                .handleKafkaTransaction(outputMessages, consumerRecord, messageAdapter.getMessageLogger());
    }

    /**
     * Determines if a message needs to be skipped. If it does, sets the value on the
     * message adapter to be checked later. A message would need to be skipped if the
     * destination message service does not exist for the incoming message. This should
     * never happen but is a catch-all in case a message is sent with an incorrect destination.
     *
     * @param messageAdapter message adapter
     * @return message adapter to continue rx java processing
     */
    private MessageAdapter checkIfNeedToBeSkipped(MessageAdapter messageAdapter) {
        String messageService = messageAdapter.getMessageService();

        // If destination message service doesn't exist, skip the message.
        if (!StringUtils.isEmpty(messageService)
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
        MPFMessageClass messageClass = messageAdapter.getMessageClass();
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
        return messageAdapter;
    }

    /**
     * Decode input kafka message. This method determines what version message is coming in and
     * creates the appropriate MessageAdapter and sets it on the controller.
     * Decodes the message as V1 and if that fails, will check V2. Default throw and exception if
     * no version matches.
     *
     * @param recordValue mpf kafka message to decode
     * @return message adapter to continue rx java processing
     */
    private Single<MessageAdapter> decodeInputKafkaMessage(String recordValue) {
        contextLogger.debug(() -> "Kafka message is " + MessageUtils.censorAuthZToken(recordValue));
        return Json.decodeValue(recordValue, MPFKafkaMessageInternal.class).toMaybe()
                .flatMapSingle(decodedMessage -> MessageAdapterV1Impl.createAdapter(vertx, decodedMessage,
                        moduleContext, contextLogger, contextReqs, mpfs3Client))
                .onErrorResumeNext(ign -> {
                    contextLogger.debug("Kafka message failed decode for version 1 MPFKafkaMessageInternal class."
                            + " Trying to decode for version 2 Message class.");
                    return Json.decodeValue(recordValue, Message.class).toMaybe()
                            .flatMapSingle(decodedMessage -> MessageAdapterV2Impl.createAdapter(vertx, decodedMessage,
                                    moduleContext, contextLogger, contextReqs, mpfs3Client));
                })
                .doOnError(err -> contextLogger.error("Error creating MessageAdapter. "
                        + "No version found for kafka message while decoding: "
                        + MessageUtils.censorAuthZToken(recordValue) + ". Error: " + err));
    }

    /**
     * Fetches the message handler FQN's.
     *
     * @param messageAdapter message adapter
     * @return map of messageHandlerFQN and ownerId
     */
    private Single<Map<String, String>> getMessageHandlerFQNs(MessageAdapter messageAdapter) {
        MPFMessageClass messageClass = messageAdapter.getMessageClass();
        Set<String> messageServices;
        // Means this is pub sub for fact
        if (MPFMessageClass.FACT.equals(messageClass) && messageAdapter.getMessageService() == null) {
            messageServices = messageHandlerRegistry.getNotificationHandlers()
                    .getNotificationMessageServicesForMessageType(messageAdapter.getMessageType());
        } else {
            // For facts, it could also have a destination service if it's a retry instead of the first time publish
            messageServices = Set.of(messageAdapter.getMessageService());
        }

        return Observable.fromIterable(messageServices)
                .flatMapSingle(messageService -> includePrefixForFQN(messageAdapter, messageService))
                .toMap(Pair::getLeft, Pair::getRight);
    }

    /**
     * Collects the message processors. Creates a list of message payload and message processor pairs.
     * The payload will be paired with its corresponding processor.
     *
     * @param messageAdapter message adapter
     * @param mpfPayload     incoming message payload
     * @return list of pairs of message payload and message processor
     */
    private Single<Map<TLMessageProcessor, MPFPayloadBase>> getMessageProcessors(
            MessageAdapter messageAdapter, MPFPayloadBase mpfPayload) {
        return Single.just(mpfPayload)
                .flatMap(messageInternal -> {
                    MPFMessageClass messageClass = messageAdapter.getMessageClass();
                    contextLogger.info("getting processor for msg class {}", messageAdapter.getMessageClass());
                    return getMessageHandlerFQNs(messageAdapter)
                            .flatMap(msgHandlerFQNs -> {
                                TLMessageHandlersRepo repository;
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
                    Optional<TLMessageProcessor> messageProcessorOptional =
                            messageHandlersRepo.getMessageHandler(messageHandlerFQN.getKey());
                    if (messageProcessorOptional.isEmpty()) {
                        if (messageHandlersRepo instanceof TLDeciderHandlersRepo) {
                            messageAdapter.getMessageLogger().info("Lookup default decider for {}", messageHandlerFQN);
                            // look up if there is a default decider
                            String defaultDeciderFQN = messageHandlerFQN.getKey()
                                    .replace(messageType, DEFAULT_DECIDER_MESSAGE_TYPE);
                            messageProcessorOptional = messageHandlersRepo.getMessageHandler(defaultDeciderFQN);
                        } else if (messageHandlersRepo instanceof TLErrorHandlersRepo) {
                            messageAdapter.getMessageLogger().info("Lookup default error handler for {}", messageHandlerFQN);
                            messageProcessorOptional = messageHandlersRepo.getMessageHandler("*");
                        }
                    }
                    if (messageProcessorOptional.isEmpty()) {
                        messageAdapter.getMessageLogger().info("Message handler {} not found, "
                                + "the message is not for this app?", messageHandlerFQN);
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
     * @return pair of message handler FQN (with the prefix) and owner id
     */
    private Single<Pair<String, String>> includePrefixForFQN(MessageAdapter messageAdapter,
                                                             String messageServiceName) {
        String messageType = messageAdapter.getMessageType();
        String appName = moduleContext.getAppName();
        String owner = messageAdapter.getContextualOwner();
        boolean isDecider = DeciderMessageUtils.isDeciderMessageClass(messageAdapter.getMessageClass());

        return PropertiesUtils.disableRouting()
                ? Single.just(
                Pair.of(StringUtils.joinWith(":", messageServiceName, messageType), owner))
                : prefixLookupManager.getMsgHandlerPrefix(appName, owner, messageServiceName, messageType, isDecider)
                .map(pair -> Pair.of(pair.getLeft() + StringUtils.joinWith(":", messageServiceName, messageType),
                        pair.getRight()));
    }

}
