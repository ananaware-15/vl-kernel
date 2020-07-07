/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFMessageController;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.repo.TLActivityHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLDecidersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLNotificationHandlersRepo;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.kafka.client.config.TLKafkaConsumerConfig;
import com.tracelink.kafka.client.config.TLKafkaProducerConfig;
import com.tracelink.kafka.client.util.AWSKafkaUtil;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getTimeNow;

/**
 * The class for mpf consumer
 */
public class MPFConsumer {

    private Vertx vertx;
    private ModuleContext moduleContext;
    private ContextLogger contextLogger;
    private MPFConsumerConfig config;
    private TLDecidersRepo decidersRepo;
    private TLActivityHandlersRepo activityHandlersRepo;
    private TLNotificationHandlersRepo notificationHandlersRepo;
    private PrefixLookupManager prefixLookupManager;
    private MPFConfigRetriever mpfConfigRetriever;
    private KafkaConsumer kafkaConsumer;
    private KafkaProducer kafkaProducer;
    private MPFS3Helper mpfs3Helper;
    private ClassLoader moduleClassLoader;
    private CountDownLatch shutdownLatch = new CountDownLatch(1);
    private volatile boolean shuttingdown = false;

    /**
     * Constructor for MPFConsumer
     *
     * @param vertx         - vertx
     * @param moduleContext - module context
     * @param contextLogger - context logger
     * @param config        - MPFConsumerConfig
     */
    public MPFConsumer(Vertx vertx, ModuleContext moduleContext,
                       ContextLogger contextLogger, MPFConsumerConfig config) {
        this.vertx = vertx;
        this.moduleContext = moduleContext;
        this.contextLogger = contextLogger;
        this.config = config;
        this.decidersRepo = TLDecidersRepo.getInstance();
        this.activityHandlersRepo = TLActivityHandlersRepo.getInstance();
        this.notificationHandlersRepo = TLNotificationHandlersRepo.getInstance();
        this.prefixLookupManager = PrefixLookupRegistry.getPrefixLookupManager();
        this.mpfConfigRetriever = MPFConfigRetrieverRegistry.getTlMpfConfigRetriever();
        this.mpfs3Helper = new MPFS3HelperImpl(contextLogger, moduleContext);
    }

    /**
     * The method to initialize the MPFConsumer
     *
     * @return Completable
     */
    public Completable init() {

        return AWSKafkaUtil.getInstance()
                .getBootstrapServerAddresses()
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
                    .build();

            // TODO Refactor configs
            Map<String, String> consumerConfigs = kafkaConsumerConfig.toMap();
            kafkaConsumer = KafkaConsumer.create(vertx, consumerConfigs);
            return kafkaConsumer;
        }).flatMapCompletable(consumer -> consumer.rxSubscribe(config.getTopicsToPoll()))
                .doOnComplete(() -> contextLogger.debug("Successfully Subscribe topics: {}", config.getTopicsToPoll()))
                .doOnError(err -> contextLogger.error("Fail to create kafka consumer", err));
    }

    private Completable createKafkaProducer(String bootstrapServerAddress) {
        return Single.fromCallable(() -> {
            TLKafkaProducerConfig kafkaProducerConfig = TLKafkaProducerConfig.builder()
                    .withBootstrapServers(bootstrapServerAddress)
                    .withRetries(3)
                    .withIsLocal(PropertiesUtils.isLocal())
                    .withTransactionalId()
                    .build();

            // TODO Refactor configs
            Map<String, String> producerConfigs = kafkaProducerConfig.toMap();
            kafkaProducer = KafkaProducer.create(vertx, producerConfigs);
            return kafkaProducer;
        }).flatMapCompletable(KafkaProducer::rxInitTransactions)
                .doOnComplete(() -> contextLogger.info("Successfully initialized transactions for kafka producer."))
                .doOnError(err -> contextLogger.error("Fail to create kafka producer", err));
    }

    /**
     * The method to start poll
     *
     * @return Completable
     */
    public Completable startPoll() {
        return init()
                .doOnComplete(() -> {
                    vertx.setPeriodic(config.getConsumerPollIntervalMs(), timerId -> {
                        poll().subscribe();
                        if (shuttingdown) {
                            vertx.cancelTimer(timerId);
                            shutdownLatch.countDown();
                        }
                    });
                })
                .doOnError(err -> contextLogger.error("Fail to init consumer", err))
                .doOnComplete(() -> contextLogger.debug("Successfully init MPFConsumer"));

    }

    /**
     * The method to stop poll
     *
     * @return Completable
     */
    public Completable stopPoll() {
        return Completable.fromRunnable(() -> {
            shuttingdown = true;
            Try.run(() -> shutdownLatch.await());
        });
    }

    /**
     * Checks whether polling is shutting down for this MPFConsumer.
     *
     * @return true if shutting down, false otherwise.
     */
    public boolean isShuttingdown() {
        return shuttingdown;
    }

    private Completable poll() {

        return kafkaConsumer.rxPoll(Duration.ofMillis(config.getConsumerPollIntervalMs()))
                .observeOn(Schedulers.io())
                .flatMapCompletable(records -> {
                    KafkaConsumerRecords kafkaConsumerRecords = (KafkaConsumerRecords<String, String>) records;
                    if (kafkaConsumerRecords.isEmpty()) {
                        contextLogger.debug("There is no records available, will skip and go for next poll.");
                        return Completable.complete();
                    } else {
                        return processConsumerRecords(kafkaConsumerRecords);
                    }
                });
    }

    private Completable processConsumerRecords(KafkaConsumerRecords kafkaConsumerRecords) {

        List<KafkaConsumerRecord<String, String>> recordList = new ArrayList<>();

        for (int i = 0; i < kafkaConsumerRecords.size(); i++) {
            recordList.add(kafkaConsumerRecords.recordAt(i));
        }

        return Observable.fromIterable(recordList)
                .flatMapCompletable(this::processConsumerRecord)
                // TODO make sure handled all errors and commit messages
                // TODO For notification handlers, only retry those failed ones
                .onErrorResumeNext(err -> {
                    contextLogger.error("Something bad, exception not handled by the system.", err);
                    return Completable.complete();
                })
                // TODO change info to debug after wrapping up
                .doOnComplete(() -> contextLogger.info("Successfully processed {} message/messages", recordList.size()))
                .doOnError(err -> contextLogger.error("Fail to processed messages"));
    }

    private Completable processConsumerRecord(KafkaConsumerRecord<String, String> consumerRecord) {

        return Try.ofNullable(consumerRecord.value())
                .flatMap(recordValue -> {
                    // TODO Change info to debug after wrapping up
                    contextLogger.info("message is {}", recordValue);
                    return Json.decodeValue(recordValue, MPFKafkaMessageInternal.class);
                })
                .onFailure(err -> contextLogger.error("Fail to decode MPFKafkaMessageInternal", err))
                .map(mpfKafkaMessageInternal -> {
                    // TODO Change info to debug after wrapping up
                    contextLogger.info("retrieving message from s3 with object id: "
                            + mpfKafkaMessageInternal.getS3ObjectId());
                    return mpfs3Helper.getMPFMessageFromS3(mpfKafkaMessageInternal);
                })
                .get()
                .map(this::checkIfNeedToBeSkipped)
                .flatMapCompletable(mpfMessageInternal -> {
                    if (mpfMessageInternal.getMpfHeaderInternal().getNeedSkip()) {
                        // skip the record
                        return Completable.complete();
                    } else {
                        mpfMessageInternal.getMpfHeaderInternal().setConsumedTime(getTimeNow());
                        return processRecord(mpfMessageInternal, consumerRecord);
                    }
                });

    }

    private MessageInternal checkIfNeedToBeSkipped(MessageInternal messageInternal) {
        //TODO If destination message service is not belong to the current message pipeline,
        // then will skip this message.
        return messageInternal;
    }

    private Completable processRecord(MessageInternal messageInternal,
                                      KafkaConsumerRecord<String, String> consumerRecord) {
        return buildMPFMessageControllers(messageInternal)
                .flatMapObservable(Observable::fromIterable)
                .doOnComplete(() -> {
                    System.out.println("fromIterable completed: ");
                })
                .doOnError(err -> {
                    System.out.println("fromIterable err: " + err);
                })
                .flatMapSingle(MPFMessageController::processMessage)
                .doOnComplete(() -> {
                    System.out.println("processRecord completed: ");
                })
                .doOnError(err -> {
                    System.out.println("processRecord err: " + err);
                })
                .flatMapSingle(this::uploadTos3)
                .doOnComplete(() -> {
                    System.out.println("uploadTos3 completed: ");
                })
                .doOnError(err -> {
                    System.out.println("uploadTos3 err: " + err);
                })
                .flatMapCompletable(kafkaInternalList -> handleKafkaTransaction(kafkaInternalList, consumerRecord))
                .doOnComplete(() -> {
                    System.out.println("handleKafkaTransaction completed: ");
                })
                .doOnError(err -> {
                    System.out.println("handleKafkaTransaction err: " + err);
                })
                ;
    }

    /**
     * Uploads the list of messages to their appropriate s3 buckets.
     *
     * @param messageInternals the list of messages to upload.
     * @return a list of kafka messages that have references to the stored messages.
     */
    private Single<List<MPFKafkaMessageInternal>> uploadTos3(List<MessageInternal> messageInternals) {
        return Observable.fromIterable(messageInternals)
                .flatMapSingle(messageInternal -> mpfs3Helper.saveMPFMessageToS3(messageInternal))
                .toList();
    }

    /**
     * Handles the outgoing kafka message if the list of messages is not empty.
     *
     * @param outputMessages the list of outgoing kafka messages.
     * @return Completable.
     */
    private Completable handleKafkaTransaction(List<MPFKafkaMessageInternal> outputMessages,
                                               KafkaConsumerRecord<String, String> consumerRecord) {
        if (outputMessages.isEmpty()) {
            contextLogger.info("outputMessages is empty.");
            return kafkaConsumer.rxCommit();
        }
        return kafkaProducer.rxBeginTransaction().andThen(
                Single.just(outputMessages)
                        .flatMapObservable(Observable::fromIterable)
                        .flatMapSingle(MessageUtils::getKafkaProducerRecord)
                        .flatMapSingle(kafkaProducer::rxSend)
                        .toList()
                        .flatMapCompletable(recordMetadataList -> {
                            contextLogger.info("Sending offsets to the given topic/partition. sdk");

                    /*  The transactional producer will handle all messages coming in between
                        rxBeginTransaction and the rxCommitTransaction calls. Any failure in between
                        will result in an aborted transaction. */
                            Map<TopicPartition, OffsetAndMetadata> consumerOffsetsMap = new HashMap<>();
                            consumerOffsetsMap.put(
                                    new TopicPartition(consumerRecord.topic(), consumerRecord.partition()),
                                    new OffsetAndMetadata(consumerRecord.offset(), ""));

                            kafkaProducer.getDelegate().unwrap().sendOffsetsToTransaction(
                                    consumerOffsetsMap, config.getConsumerGroupName());

                            contextLogger.info("Offsets sent. " + consumerOffsetsMap
                                    + ", topic: " + consumerRecord.topic()
                                    + ", partition: " + consumerRecord.partition()
                                    + ", offset: " + consumerRecord.offset());

                    /*  The producer will send updated offsets to the given topic/partition
                        group for this transaction based on the received record metadata from the
                        send calls. It will be done atomically with the
                        kafkaProducer call below.
                        The consumer should not commit manually unless no outgoing messages are being sent.*/
                            return kafkaProducer.rxCommitTransaction()
                                    .onErrorResumeNext(error -> {
                                        contextLogger.error("Aborting the transaction due to sdk error: " + error);
                                        return kafkaProducer.rxAbortTransaction()
                                                .doOnError(th -> {
                                                    contextLogger.error("rxAbortTransaction error: " + th);
                                                })
                                                .doOnComplete(() -> {
                                                    contextLogger.info("rxAbortTransaction completed.");
                                                });
                                    })
                                    .doOnComplete(() -> {
                                        contextLogger.info("rxCommitTransaction sdk completed.");
                                    });
                        })
                        .onErrorResumeNext(error -> {
                            contextLogger.info("Aborting the transaction due to sdk error: " + error);
                            return kafkaProducer.rxAbortTransaction()
                                    .doOnError(th -> {
                                        contextLogger.error("rxAbortTransaction error: " + th);
                                    })
                                    .doOnComplete(() -> {
                                        contextLogger.info("rxAbortTransaction completed.");
                                    });
                        })
        );
    }

    private Single<List<MPFMessageController>> buildMPFMessageControllers(MessageInternal messageInternal) {

        return getMessageProcessors(messageInternal)
                .doOnSuccess(l -> {
                    System.out.println("l: " + l);
                })
                .doOnError(err -> {
                    System.out.println("err: " + err);
                })
                .flatMapObservable(Observable::fromIterable)
                .map(messageProcessor -> buildMPFMessageController(messageInternal, messageProcessor))
                .toList();

    }

    private MPFMessageController buildMPFMessageController(MessageInternal messageInternal,
                                                           TLMessageProcessor messageProcessor) {
        System.out.println("buildMPFMessageController: ");

        return MPFMessageController
                .builder()
                .withTLMessageProcessor(messageProcessor)
                .withMPFMessageInternal(messageInternal)
                .withModuleContext(moduleContext)
                .build();
    }

    private Single<List<TLMessageProcessor>> getMessageProcessors(MessageInternal mpfMessageInternal) {
        return Single.just(mpfMessageInternal)
                .doOnSuccess(l -> {
                    System.out.println("getMessageProcessors: " + l);
                })
                .doOnError(err -> {
                    System.out.println("getMessageProcessors err: " + err);
                })
                .flatMap(messageInternal -> {

                    MPFHeaderInternal mpfHeader = mpfMessageInternal.getMpfHeaderInternal();
                    DNPMessageHeaderInternal messageHeader = mpfMessageInternal.getDnpMessageHeaderInternal();
                    MPFMessageClass messageClass = mpfHeader.getMessageClass();

                    return getMessageHandlerFQNs(mpfHeader, messageHeader)
                            .doOnSuccess(l -> {
                                System.out.println("getMessageHandlerFQNs: " + l);
                            })
                            .doOnError(err -> {
                                System.out.println("getMessageHandlerFQNs err: " + err);
                            })
                            .flatMap(msgHandlerFQNs -> {
                                if (MPFMessageClass.FACT.equals(messageClass)) {
                                    // look for notification handler
                                    return getMessageProcessorsFromRepo(msgHandlerFQNs, notificationHandlersRepo,
                                            mpfHeader.getInputMessageType());
                                } else if (MPFMessageClass.REQUEST.equals(messageClass)) {
                                    // look for activity handler
                                    return getMessageProcessorsFromRepo(msgHandlerFQNs, activityHandlersRepo,
                                            mpfHeader.getInputMessageType());
                                } else if (MPFMessageClass.RESPONSE.equals(messageClass)
                                        || MPFMessageClass.END_MESSAGE_PROCESSING.equals(messageClass)
                                        || MPFMessageClass.ERR_RESPONSE.equals(messageClass)
                                        || MPFMessageClass.START_MESSAGE_PROCESSING.equals(messageClass)) {
                                    // look for decider handler
                                    return getMessageProcessorsFromRepo(msgHandlerFQNs, decidersRepo,
                                            mpfHeader.getInputMessageType())
                                            .doOnSuccess(l -> {
                                                System.out.println("getMessageProcessorsFromRepo: " + l);
                                            })
                                            .doOnError(err -> {
                                                System.out.println("getMessageProcessorsFromRepo err: " + err);
                                            })
                                            ;
                                } else {
                                    throw new IllegalArgumentException("Invalid message class: " + messageClass);
                                }
                            });
                })
                .doOnSuccess(l -> {
                    System.out.println("after getMessageProcessors: " + l);
                })
                .doOnError(err -> {
                    System.out.println("after getMessageProcessors err: " + err);
                })
                ;
    }

    private Single<List<String>> getMessageHandlerFQNs(MPFHeaderInternal mpfHeader,
                                                       DNPMessageHeaderInternal dnpMessageHeaderInternal) {
        MPFMessageClass messageClass = mpfHeader.getMessageClass();
        Set<String> messageServices;
        // Means this is pub sub for fact
        if (MPFMessageClass.FACT.equals(messageClass) && mpfHeader.getDestinationMessageService() == null) {
            messageServices = notificationHandlersRepo.getNotificationMessageServices();
        } else {
            // For fact it could also has a destination service if it's a retry not the first time publish
            messageServices = Set.of(mpfHeader.getDestinationMessageService());
        }

        return Observable.fromIterable(messageServices)
                .flatMapSingle(messageService -> {
                    String messageHandlerName = String.format("%s:%s", messageService, mpfHeader.getInputMessageType());
                    contextLogger.debug("message handler name is {}", messageHandlerName);
                    return includePrefixForFQN(dnpMessageHeaderInternal, messageHandlerName);
                }).toList();
    }

    private Single<String> includePrefixForFQN(DNPMessageHeaderInternal dnpMessageHeaderInternal,
                                               String messageHandlerName) {
        return Single.just("")
                .flatMap(emptyPrefix -> {
                    if (PropertiesUtils.disableRouting()) {
                        return Single.just(emptyPrefix);
                    } else {
                        return prefixLookupManager.getMsgHandlerPrefix(moduleContext.getAppName(),
                                dnpMessageHeaderInternal.getOwnerId(), messageHandlerName);
                    }
                }).map(prefix -> String.format("%s%s", prefix, messageHandlerName));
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
                            contextLogger.debug("Lookup default decider for {}", messageHandlerFQN);
                            // look up if there is a default decider
                            String defaultDeciderFQN = messageHandlerFQN
                                    .replace(messageType, DEFAULT_DECIDER_MESSAGE_TYPE);
                            messageProcessorOptional = messageHandlersRepo.getMessageHandler(defaultDeciderFQN);
                        }
                    }
                    if (messageProcessorOptional.isEmpty()) {
                        contextLogger.info("Message handler {} not found, "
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
}
