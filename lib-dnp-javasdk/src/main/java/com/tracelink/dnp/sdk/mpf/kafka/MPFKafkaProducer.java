/*
 *  Copyright (C) 2023. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.ContainerMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SizeBasedWorkQueueManager;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.kafka.client.config.KafkaConfigValidator;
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
import org.apache.kafka.common.record.CompressionType;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MPF_TARGET_APP_HEADER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.KAFKA_REQUEST_LATENCY_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.KAFKA_REQUEST_SIZE_BYTES_SUMMARY;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CALLING_APP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_NUMBER_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PRODUCER_BYTES_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PRODUCER_PARTITION_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_SIZE_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_TOPIC_NAME_TAG;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.PARTITIONER_CLASS;

/**
 * MPF Kafka Producer. Contains all generic kafka producer operations.
 * This is a Singleton class and should be accessed by calling getInstance()
 * after calling init().
 * Created by alyman on 27Oct2021
 */
public class MPFKafkaProducer implements TLKafkaProducer {
    public static final String INVALID_COMPRESSION_TYPE = "{} is not a valid compression type. Configured value must be"
            + " one of: {}. Compression type defaulted to '{}’";
    private KafkaProducer<Object, String> kafkaProducer;
    private final Vertx vertx;
    private final ContextLogger contextLogger;
    private static TLKafkaProducer kafkaProducerInstance;
    private static volatile boolean initialized = false;
    private static AtomicBoolean kafkaProducerCreated = new AtomicBoolean(false);
    private final MetricRegistry metricRegistry;
    private final DistributionSummary kafkaMetricRecordSize;
    private final Timer kafkaMetricTimer;
    public static final CompressionType DEFAULT_MPF_COMPRESSION_TYPE = CompressionType.LZ4;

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

        metricRegistry = ContainerMetricRegistry.getInstance();
        kafkaMetricRecordSize = metricRegistry.summary(KAFKA_REQUEST_SIZE_BYTES_SUMMARY);
        kafkaMetricTimer = metricRegistry.timer(KAFKA_REQUEST_LATENCY_TIMER);
    }

    /**
     * Creates the kafka producer object.
     *
     * @return completable
     */
    public Completable createKafkaProducer() {
        if (kafkaProducerCreated.compareAndSet(false,true)) {
            return MPFConfigRetriever.getInstance().getKafkaBootstrapServerAddress()
                    .flatMapCompletable(bootstrapServerAddress ->
                            Completable.fromAction((() -> createKafkaProducer(bootstrapServerAddress))))
                    .doOnComplete(() -> contextLogger.info(() -> "Successfully initialized kafka producer."))
                    .doOnError(err -> {
                        kafkaProducerCreated.set(false);
                        contextLogger.error("Failed to create kafka producer", err);
                    });
        }
        return Completable.complete();
    }

    /**
     * Create the Kafka Producer.
     *
     * @param bootstrapServerAddress Boostrap server address
     */
    private synchronized void createKafkaProducer(String bootstrapServerAddress) {
        TLKafkaProducerConfig.TLKafkaProducerConfigBuilder builder = TLKafkaProducerConfig.builder()
                .withBootstrapServers(bootstrapServerAddress)
                .withRetries(3)
                .withCompressionType(getCompressionType())
                .withIsLocal(PropertiesUtils.isLocal());

        TLKafkaProducerConfig kafkaProducerConfig = builder.build();

        Map<String, String> producerConfigs = kafkaProducerConfig.toMap();
        producerConfigs.put(PARTITIONER_CLASS, MPFCustomPartitioner.class.getCanonicalName());
        kafkaProducer = KafkaProducer.create(vertx, producerConfigs);
    }

    /**
     * Verifies that the configured compression type is valid. If not, defaults to LZ4.
     *
     * Note: SNAPPY is not currently supported.
     *
     * @return CompressionType to use for KafkaProducer
     */
    private CompressionType getCompressionType() {
        String configuredCompression = EnvironmentUtils.getMessageProducerCompressionType();
        Set<String> validCompressionTypes = KafkaConfigValidator.getValidCompressionTypes();
        // Snappy not currently supported
        validCompressionTypes.remove(CompressionType.SNAPPY.name);
        if (validCompressionTypes.contains(configuredCompression)) {
            return CompressionType.forName(configuredCompression);
        } else {
            contextLogger.warn(INVALID_COMPRESSION_TYPE, configuredCompression,
                    String.join(",", validCompressionTypes),
                    DEFAULT_MPF_COMPRESSION_TYPE.name);
            return DEFAULT_MPF_COMPRESSION_TYPE;
        }
    }

    /**
     * Recreates the Kafka producer by setting the kafkaProducer to null and calling
     * the createKafkaProducer method.
     *
     * @return a Completable
     */
    public Completable recreateKafkaProducer() {
        return Completable.fromAction(this::dispose)
                .andThen(Completable.defer(this::createKafkaProducer));
    }

    /**
     * Handles the outgoing kafka message if the list of messages is not empty.
     *
     * @param outputMessages the list of pairs of kafka topics and payloads
     * @param consumerRecord incoming consumer record
     * @param messageLogger  message logger
     * @return Completable
     */
    @Override
    public Completable publishKafkaMessages(List<KafkaOutboundMessageWrapper> outputMessages,
                                                KafkaConsumerRecord<String, String> consumerRecord,
                                                ContextLogger messageLogger) {
        return Observable.fromIterable(outputMessages)
                .flatMapCompletable(this::publishKafkaMessage)
                .retryWhen(this::recreateProducerOnInvalidPidMappingException);
    }

    /**
     * Publishes a single Kafka message
     *
     * @param outboundKafkaMessage The wrapper object containing all the values for the Kafka message
     * @return Completable
     */
    @Override
    public Completable publishKafkaMessage(KafkaOutboundMessageWrapper outboundKafkaMessage) {
        return publishRecord(outboundKafkaMessage, kafkaMetricRecordSize, kafkaMetricTimer).ignoreElement();
    }

    /**
     * Publish a producer record.
     *
     * @param kafkaOutboundMessageWrapper       record wrapper with partitionGroupConfiguration
     * @param recordSize                        metric to record size
     * @param sendTimer                         metric to record send time
     * @return Record metadata
     */
    private Single<RecordMetadata> publishRecord(KafkaOutboundMessageWrapper kafkaOutboundMessageWrapper,
                                                 DistributionSummary recordSize,
                                                 Timer sendTimer) {
        KafkaProducerRecord<Object, String> record = kafkaOutboundMessageWrapper.toProducerRecord();
        record.addHeader(SizeBasedWorkQueueManager.MPF_TOTAL_MESSAGE_SIZE_HEADER,
                String.valueOf(kafkaOutboundMessageWrapper.getTotalMessageSize()));
        recordSize.record(record.value().getBytes(StandardCharsets.UTF_8).length);
        if (Objects.nonNull(kafkaOutboundMessageWrapper.getTargetApplication())) {
            record.addHeader(MPF_TARGET_APP_HEADER, kafkaOutboundMessageWrapper.getTargetApplication());
        }
        Timer.Sample sample = Timer.start();
        String partitionGroupName = kafkaOutboundMessageWrapper.getPartitionGroupConfiguration()
                .getPartitionGroupName();
        return kafkaProducer.rxSend(record)
                .observeOn(Schedulers.io())
                .doOnSuccess(recordMetadata -> {
                    incrementProducerPartitionCounters(
                            recordMetadata.getTopic(),
                            partitionGroupName,
                            recordMetadata.getPartition(),
                            kafkaOutboundMessageWrapper);
                    contextLogger.debug(() -> String.format("Chosen partition for topic %s and partitionGroupName "
                                    + "%s: %d", recordMetadata.getTopic(), partitionGroupName,
                            recordMetadata.getPartition()));
                })
                .doOnEvent((ign, ex) -> sample.stop(sendTimer));
    }

    /**
     * Increments the producer counter metric for the given topic, partitionGroupName, and partition number.
     *
     * @param topic              Topic the message will be published to
     * @param partitionGroupName Partition Group the message will be published to
     * @param partitionNumber    Partition Number the message will be published to
     * @param messageWrapper     Wrapper containing all the values for the Kafka message
     */
    private void incrementProducerPartitionCounters(String topic, String partitionGroupName, int partitionNumber,
                                                    KafkaOutboundMessageWrapper messageWrapper) {
        Map<String, String> tags = new HashMap<>();
        tags.put(MESSAGE_TOPIC_NAME_TAG, topic);
        tags.put(MESSAGE_PARTITION_GROUP_NAME_TAG, partitionGroupName);
        tags.put(MESSAGE_PARTITION_NUMBER_TAG, String.valueOf(partitionNumber));
        tags.put(MESSAGE_CALLING_APP_NAME_TAG, messageWrapper.getCallingAppName());
        metricRegistry.counter(MESSAGE_PRODUCER_BYTES_COUNTER, tags)
                .increment(messageWrapper.getTotalMessageSize());

        tags.put(MESSAGE_SIZE_TAG, messageWrapper.getMessageSizeBucket());
        metricRegistry.counter(MESSAGE_PRODUCER_PARTITION_COUNTER, tags).increment();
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
                return recreateKafkaProducer()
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
        kafkaProducerCreated.set(false);
    }
}

