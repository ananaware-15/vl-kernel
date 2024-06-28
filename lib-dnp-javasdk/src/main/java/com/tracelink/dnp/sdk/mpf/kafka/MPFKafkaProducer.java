/*
 *  Copyright (C) 2023. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFPartitionGroupInfoRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.kafka.client.config.TLKafkaProducerConfig;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.kafka.client.producer.RecordMetadata;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
import org.apache.kafka.common.errors.InvalidPidMappingException;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.KAFKA_REQUEST_LATENCY_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.KAFKA_REQUEST_SIZE_BYTES_SUMMARY;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MPF_CUSTOM_PARTITIONER_CLASSPATH;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.PARTITIONER_CLASS;

/**
 * MPF Kafka Producer. Contains all generic kafka producer operations.
 * This is a Singleton class and should be accessed by calling getInstance()
 * after calling init().
 * Created by alyman on 27Oct2021
 */
public class MPFKafkaProducer implements TLKafkaProducer {
    private KafkaProducer<Object, String> kafkaProducer;
    private final Vertx vertx;
    private final ContextLogger contextLogger;
    private static TLKafkaProducer kafkaProducerInstance;
    private static volatile boolean initialized = false;

    private final DistributionSummary kafkaMetricRecordSize;
    private final Timer kafkaMetricTimer;

    /**
     * Initialization for mpf kafka producer.
     *
     * @param vertx         vertx instance
     * @param moduleContext module context
     */
    public static synchronized void init(Vertx vertx, ModuleContext moduleContext) {
        if (!initialized) {
            var producer = new MPFKafkaProducer(vertx, moduleContext);
            kafkaProducerInstance =
                    CircuitBreakerProxy.newProxyInstance(producer, TLKafkaProducer.class, "kafka.producer");
            initialized = true;
        }
    }

    /**
     * Retrieve the instance of MPF Kafka Producer.
     * If it has not been initialized yet, throw an exception.
     *
     * @return instance of MPF Kafka Producer
     */
    public static TLKafkaProducer getInstance() {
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
     */
    private MPFKafkaProducer(Vertx vertx, ModuleContext moduleContext) {
        this.vertx = vertx;
        this.contextLogger = MessageUtils.createContextLogger(moduleContext, this.getClass().getName());

        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        kafkaMetricRecordSize = metricRegistry.summary(MPFKafkaConsumer.class, KAFKA_REQUEST_SIZE_BYTES_SUMMARY);
        kafkaMetricTimer = metricRegistry.timer(MPFKafkaConsumer.class, KAFKA_REQUEST_LATENCY_TIMER);
    }

    /**
     * Creates the kafka producer object.
     *
     * @param bootstrapServerAddress bootstrap server address
     * @return completable
     */
    @Override
    public Completable createKafkaProducer(String bootstrapServerAddress) {
        if (null != kafkaProducer) {
            return Completable.complete();
        }
        return Completable.fromAction(() -> {

            TLKafkaProducerConfig.TLKafkaProducerConfigBuilder builder = TLKafkaProducerConfig.builder()
                    .withBootstrapServers(bootstrapServerAddress)
                    .withRetries(3)
                    .withIsLocal(PropertiesUtils.isLocal());

            TLKafkaProducerConfig kafkaProducerConfig = builder.build();

            Map<String, String> producerConfigs = kafkaProducerConfig.toMap();
            producerConfigs.put(PARTITIONER_CLASS, MPF_CUSTOM_PARTITIONER_CLASSPATH);
            kafkaProducer = KafkaProducer.create(vertx, producerConfigs);
        })
                .doOnComplete(() -> contextLogger.debug(() -> "Successfully initialized kafka producer."))
                .doOnError(err -> contextLogger.error("Fail to create kafka producer", err));
    }

    /**
     * Recreates the Kafka producer by setting the kafkaProducer to null and calling
     * the createKafkaProducer method.
     *
     * @param bootstrapServerAddress bootstrap server address
     * @return a Completable
     */
    @Override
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
     *     Single(false) if the producer committed the message to kafka.
     */
    @Override
    public Single<Boolean> handleKafkaTransaction(List<KafkaOutboundMessageWrapper> outputMessages,
                                                  KafkaConsumerRecord<String, String> consumerRecord,
                                                  ContextLogger messageLogger) {
        return Observable.fromIterable(outputMessages)
                .flatMapSingle(this::publishKafkaMessageTransactional)
                .toList()
                .map(recordMetadata -> true)
                .retryWhen(this::recreateProducerOnInvalidPidMappingException);
    }

    /**
     * Publish kafka message to the transactional producer. This requires a transaction to work against.
     * rxBeginTransaction must be called before this method.
     *
     * @param outboundKafkaMessage message to send
     * @return Result of publishing the Kafka message
     */
    @Override
    public Single<RecordMetadata> publishKafkaMessageTransactional(KafkaOutboundMessageWrapper outboundKafkaMessage) {
        return publishKafkaMessage(outboundKafkaMessage, kafkaProducer);
    }

    /**
     * Publish kafka message to the non-transactional producer. This should not have a transaction to work against.
     *
     * @param outboundKafkaMessage message to send
     * @return Result of publishing the Kafka message
     */
    @Override
    public Single<RecordMetadata> publishKafkaMessageNonTransactional(
            KafkaOutboundMessageWrapper outboundKafkaMessage) {
        return publishRecord(outboundKafkaMessage, kafkaMetricRecordSize, kafkaMetricTimer);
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
        return publishRecord(producer, outboundKafkaMessage,
                kafkaMetricRecordSize, kafkaMetricTimer);
    }

    /**
     * Publish a producer record.
     *
     * @param kafkaOutboundMessageWrapper       record wrapper with partitionGroupConfiguration
     * @param recordSize                        metric to record size
     * @param sendTimer                         metric to record send time
     * @return Record metadata
     */
    @Override
    public Single<RecordMetadata> publishRecord(KafkaOutboundMessageWrapper kafkaOutboundMessageWrapper,
                                                DistributionSummary recordSize,
                                                Timer sendTimer) {
        return ProducerRegistry.getInstance().getKafkaProducer()
                .flatMap(producer -> publishRecord(producer, kafkaOutboundMessageWrapper, recordSize, sendTimer));
    }

    private Single<RecordMetadata> publishRecord(KafkaProducer<Object, String> producer,
                                                 KafkaOutboundMessageWrapper kafkaOutboundMessageWrapper,
                                                 DistributionSummary recordSize,
                                                 Timer sendTimer) {
        KafkaProducerRecord<Object, String> record = kafkaOutboundMessageWrapper.toProducerRecord();
        recordSize.record(record.value().getBytes(StandardCharsets.UTF_8).length);
        Timer.Sample sample = Timer.start();
        String partitionGroupName = kafkaOutboundMessageWrapper.getPartitionGroupConfiguration()
                .getPartitionGroupName();
        return producer.rxSend(record)
                .doOnSuccess(recordMetadata -> {
                    MPFPartitionGroupInfoRetriever.getInstance()
                            .incrementProducerPartitionCounter(
                                    recordMetadata.getTopic(),
                                    partitionGroupName,
                                    recordMetadata.getPartition(),
                                    kafkaOutboundMessageWrapper.getCallingAppName());
                    contextLogger.debug(() -> String.format("Chosen partition for topic %s and partitionGroupName "
                                    + "%s: %s", recordMetadata.getTopic(), partitionGroupName,
                            recordMetadata.getPartition()));
                })
                .doOnEvent((ign, ex) -> sample.stop(sendTimer));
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
     * Dispose method that sets the kafkaProducer to null. Used by the teardown method
     */
    @Override
    public synchronized void dispose() {
        kafkaProducer = null;
    }
}

