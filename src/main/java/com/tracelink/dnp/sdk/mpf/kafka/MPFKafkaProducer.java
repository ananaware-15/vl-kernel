/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.kafka.client.config.TLKafkaProducerConfig;

import io.reactivex.Flowable;
import io.reactivex.schedulers.Schedulers;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.kafka.client.producer.RecordMetadata;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;

import org.apache.kafka.common.errors.InvalidPidMappingException;

/**
 * MPF Kafka Producer. Contains all generic kafka producer operations.
 * This is a Singleton class and should be accessed by calling getInstance()
 * after calling init().
 * Created by alyman on 27Oct2021
 */
public class MPFKafkaProducer {
    private KafkaProducer<Object, String> kafkaProducer;
    private String transactionalId;
    private final Vertx vertx;
    private final ContextLogger contextLogger;
    private static MPFKafkaProducer kafkaProducerInstance;
    private static volatile boolean initialized = false;
    private final MPFKafkaConfig config;

    private final DistributionSummary kafkaMetricRecordSize;
    private final Timer kafkaMetricTimer;
    private final Timer kafkaOffsetMetricTimer;

    /**
     * Initialization for mpf kafka producer.
     *
     * @param vertx         vertx instance
     * @param moduleContext module context
     * @param config        kafka configuration
     */
    public static synchronized void init(Vertx vertx, ModuleContext moduleContext, MPFKafkaConfig config) {
        if (!initialized) {
            kafkaProducerInstance = new MPFKafkaProducer(vertx, moduleContext, config);
            initialized = true;
        }
    }

    /**
     * Retrieve the instance of MPF Kafka Producer.
     * If it has not been initialized yet, throw an exception.
     *
     * @return instance of MPF Kafka Producer
     */
    public static MPFKafkaProducer getInstance() {
        if (!initialized) {
            throw new IllegalStateException("MPFKafkaProducer not initialized");
        }
        return kafkaProducerInstance;
    }

    /**
     * Private constructor for creating MPF Kafka Producer.
     * Should be retrieved using getInstance() after calling init() to initialize.
     *
     * @param vertx         vertx instance
     * @param moduleContext module context
     * @param config        kafka configuration
     */
    private MPFKafkaProducer(Vertx vertx, ModuleContext moduleContext, MPFKafkaConfig config) {
        this.vertx = vertx;
        this.contextLogger = MessageUtils.createContextLogger(moduleContext, this.getClass().getName());
        this.config = config;

        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        kafkaMetricRecordSize = metricRegistry.summary(MPFKafkaConsumer.class, "kafka.request.size.bytes");
        kafkaMetricTimer = metricRegistry.timer(MPFKafkaConsumer.class, "kafka.request.latency");
        kafkaOffsetMetricTimer = metricRegistry.timer(MPFKafkaConsumer.class, "kafka.offset.request.latency");
    }

    /**
     * Creates the kafka producer object.
     *
     * @param bootstrapServerAddress bootstrap server address
     * @return completable
     */
    public Completable createKafkaProducer(String bootstrapServerAddress) {
        if (null != kafkaProducer) {
            return Completable.complete();
        }
        return Single.fromCallable(() -> {

                    TLKafkaProducerConfig.TLKafkaProducerConfigBuilder builder = TLKafkaProducerConfig.builder()
                            .withBootstrapServers(bootstrapServerAddress)
                            .withRetries(3)
                            .withIsLocal(PropertiesUtils.isLocal())
                            .withTransactionalId();

                    transactionalId = builder.getTransactionalId();
                    TLKafkaProducerConfig kafkaProducerConfig = builder.build();

                    Map<String, String> producerConfigs = kafkaProducerConfig.toMap();
                    kafkaProducer = KafkaProducer.create(vertx, producerConfigs);
                    return kafkaProducer;
                }).flatMapCompletable(KafkaProducer::rxInitTransactions)
                .doOnComplete(() -> contextLogger.debug("Successfully initialized transactions for kafka producer."))
                .doOnError(err -> contextLogger.error("Fail to create kafka producer", err));
    }

    /**
     * Recreates the Kafka producer by setting the kafkaProducer to null and calling
     * the createKafkaProducer method.
     *
     * @param bootstrapServerAddress bootstrap server address
     * @return a Completable
     */
    public Completable recreateKafkaProducer(String bootstrapServerAddress) {
        dispose();
        return createKafkaProducer(bootstrapServerAddress);
    }

    /**
     * Handles the outgoing kafka message if the list of messages is not empty.
     *
     * @param outputMessages the list of pairs of kafka topics and payloads
     * @param consumerRecord incoming consumer record
     * @param messageLogger  message logger
     * @return Single(true) if consumer has to commit the message to kafka.
     *         Single(false) if the producer committed the message to kafka.
     */
    public Single<Boolean> handleKafkaTransaction(List<KafkaOutboundMessageWrapper> outputMessages,
                                                  KafkaConsumerRecord<String, String> consumerRecord,
                                                  ContextLogger messageLogger) {

        messageLogger.info("handleKafkaTransaction: " + kafkaProducer + " - " + transactionalId);
        return Single.just(consumerRecord)
                .flatMapCompletable(record -> kafkaProducer.rxBeginTransaction())
                .andThen(Observable.fromIterable(outputMessages))
                .flatMapSingle(this::publishKafkaMessageTransactional).toList()
                .flatMap(recordMetadataList -> sendOffsetsToTransaction(consumerRecord, messageLogger))
                .retryWhen(throwableFlowable ->
                        recreateProducerOnInvalidPidMappingException((Flowable<Throwable>) throwableFlowable))
                /*  The transactional producer will handle all messages coming in between
                    rxBeginTransaction and the rxCommitTransaction calls. Any failure in between
                    will result in an aborted transaction. */
                .onErrorResumeNext(error -> {
                    messageLogger.info("Aborting the transaction due to sdk error: " + error);
                    return kafkaProducer.rxAbortTransaction()
                            .doOnError(th -> messageLogger.error("rxAbortTransaction error: " + th))
                            .doOnComplete(() -> messageLogger.debug("rxAbortTransaction completed."))
                            .toSingleDefault(true);
                });
    }

    /**
     * Publish kafka message to the transactional producer. This requires a transaction to work against.
     * rxBeginTransaction must be called before this method.
     *
     * @param outboundKafkaMessage message to send
     * @return Result of publishing the Kafka message
     */
    public Single<RecordMetadata> publishKafkaMessageTransactional(KafkaOutboundMessageWrapper outboundKafkaMessage) {
        return publishKafkaMessage(outboundKafkaMessage, kafkaProducer);
    }

    /**
     * Publish kafka message to the non-transactional producer. This should not have a transaction to work against.
     *
     * @param outboundKafkaMessage message to send
     * @return Result of publishing the Kafka message
     */
    public Single<RecordMetadata> publishKafkaMessageNonTransactional(
            KafkaOutboundMessageWrapper outboundKafkaMessage) {
        return ProducerRegistry.getInstance().getKafkaProducer()
                .flatMap(producer -> publishKafkaMessage(outboundKafkaMessage, producer));
    }

    /**
     * Publishes a single Kafka message
     *
     * @param outboundKafkaMessage The wrapper object containing all the values for the Kafka message
     * @param producer kafka producer to call rxSend on. (transactional or non-transactional)
     * @return Result of publishing the Kafka message
     */
    private Single<RecordMetadata> publishKafkaMessage(KafkaOutboundMessageWrapper outboundKafkaMessage,
                                                       KafkaProducer<Object, String> producer) {
        KafkaProducerRecord<Object, String> producerRecord = KafkaProducerRecord.create(
                outboundKafkaMessage.getTopicName(),
                outboundKafkaMessage.getKafkaMessageJson());

        kafkaMetricRecordSize.record(producerRecord.value().getBytes(StandardCharsets.UTF_8).length);
        Timer.Sample sample = Timer.start();
        return producer.rxSend(producerRecord)
                .doOnEvent((ign, ex) -> sample.stop(kafkaMetricTimer));
    }

    /**
     * Recreates the KafkaProducer if the producer throws an error that is an instance of
     * InvalidPidMappingException exception. This happens if there is no activity from the
     * producer for a given interval of time (transactional.id.expiration.ms)
     *
     * @param throwableFlowable the Flowable throwable from the method that failed
     * @return a Flowable of string that confirms if the exception was an instanceOf InvalidPidMappingException
     *         else a Flowable of error is returned.
     * @see <a href="https://kafka.apache.org/documentation/#brokerconfigs_transactional.id.expiration.ms">transactional.id.expiration.ms</a>
     * @see <a href="https://tracelink.jira.com/browse/TLNK-40706">Kafka Bug TLNK-40706</a>
     */
    private Flowable<Object> recreateProducerOnInvalidPidMappingException(Flowable<Throwable> throwableFlowable) {
        return throwableFlowable.flatMap(throwable -> {
            boolean isInvalidPidMappingException = throwable.getCause() instanceof InvalidPidMappingException
                    || throwable instanceof InvalidPidMappingException;

            if (isInvalidPidMappingException) {
                contextLogger.warn("Recreating kafka producer because of isInvalidPidMappingException");
                return MPFConfigRetriever.getInstance()
                        .getKafkaBootstrapServerAddress()
                        .doOnError(err -> contextLogger.error("Fail to get bootstrap address", err))
                        .flatMapCompletable(this::recreateKafkaProducer)
                        .subscribeOn(Schedulers.io())
                        .andThen(Flowable.just(""));
            }
            return Flowable.error(throwable);
        });
    }

    /**
     * The producer will send updated offsets to the given topic/partition
     * group for this transaction based on the received consumer records from the kafka poll.
     * It will be done atomically when the kafkaProducer calls commit.
     *
     * @param consumerRecord the consumed records from the consumer poll.
     * @param messageLogger  message logger
     * @return Single(true) if consumer has to commit the message to kafka.
     *         Single(false) if the producer committed the message to kafka.
     */
    private Single<Boolean> sendOffsetsToTransaction(KafkaConsumerRecord<String, String> consumerRecord,
                                                     ContextLogger messageLogger) {
        messageLogger.debug("Sending offsets to the given topic/partition. sdk");

        Map<TopicPartition, OffsetAndMetadata> consumerOffsetsMap = new HashMap<>();
        consumerOffsetsMap.put(
                new TopicPartition(consumerRecord.topic(), consumerRecord.partition()),
                new OffsetAndMetadata(consumerRecord.offset()));

        kafkaProducer.getDelegate().unwrap().sendOffsetsToTransaction(
                consumerOffsetsMap, config.getConsumerGroupName());

        messageLogger.debug("Offsets sent. " + consumerOffsetsMap
                + ", topic: " + consumerRecord.topic()
                + ", partition: " + consumerRecord.partition()
                + ", offset: " + consumerRecord.offset());
        Timer.Sample sample = Timer.start();
        return kafkaProducerCommit(messageLogger)
                .doOnEvent((ign, throwable) -> sample.stop(kafkaOffsetMetricTimer));
    }

    /**
     * Commits the ongoing transaction from the kafka producer. Aborts the transaction on error.
     * <p>
     * The consumer should not commit manually unless no outgoing messages are being sent or
     * the message is being skipped.
     *
     * @return Single(false) since the producer committed the message to kafka.
     */
    private Single<Boolean> kafkaProducerCommit(ContextLogger messageLogger) {
        return kafkaProducer.rxCommitTransaction()
                .onErrorResumeNext(error -> {
                    messageLogger.error("Aborting the transaction due to sdk error: " + error);
                    return kafkaProducer.rxAbortTransaction()
                            .doOnError(th -> messageLogger.error("rxAbortTransaction error: " + th))
                            .doOnComplete(() -> messageLogger.debug("rxAbortTransaction completed."));
                })
                .andThen(Completable.complete())
                .doOnComplete(() -> messageLogger.debug("rxCommitTransaction sdk completed."))
                .toSingleDefault(false);
    }

    /**
     * Dispose method that sets the kafkaProducer to null. Used by the teardown method
     */
    public synchronized void dispose() {
        kafkaProducer = null;
    }
}

