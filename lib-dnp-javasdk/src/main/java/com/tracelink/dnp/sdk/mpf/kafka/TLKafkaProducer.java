package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.kafka.client.producer.RecordMetadata;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;

import java.util.List;

public interface TLKafkaProducer {

    /**
     * Creates the kafka producer object.
     *
     * @param bootstrapServerAddress bootstrap server address
     * @return completable
     */
    Completable createKafkaProducer(String bootstrapServerAddress);

    /**
     * Recreates the Kafka producer by setting the kafkaProducer to null and calling
     * the createKafkaProducer method.
     *
     * @param bootstrapServerAddress bootstrap server address
     * @return a Completable
     */
    Completable recreateKafkaProducer(String bootstrapServerAddress);

    /**
     * Handles the outgoing kafka message if the list of messages is not empty.
     *
     * @param outputMessages the list of pairs of kafka topics and payloads
     * @param consumerRecord incoming consumer record
     * @param messageLogger  message logger
     * @return Single(true) if consumer has to commit the message to kafka.
     *     Single(false) if the producer committed the message to kafka.
     */
    Single<Boolean> handleKafkaTransaction(List<KafkaOutboundMessageWrapper> outputMessages,
                                           KafkaConsumerRecord<String, String> consumerRecord,
                                           ContextLogger messageLogger);

    /**
     * Publish kafka message to the transactional producer. This requires a transaction to work against.
     * rxBeginTransaction must be called before this method.
     *
     * @param outboundKafkaMessage message to send
     * @return Result of publishing the Kafka message
     */
    Single<RecordMetadata> publishKafkaMessageTransactional(KafkaOutboundMessageWrapper outboundKafkaMessage);

    /**
     * Publish kafka message to the non-transactional producer. This should not have a transaction to work against.
     *
     * @param outboundKafkaMessage message to send
     * @return Result of publishing the Kafka message
     */
    Single<RecordMetadata> publishKafkaMessageNonTransactional(
            KafkaOutboundMessageWrapper outboundKafkaMessage);

    /**
     * Publish a producer record.
     *
     * @param kafkaOutboundMessageWrapper       record wrapper with partitionGroupConfiguration
     * @param recordSize                        metric to record size
     * @param sendTimer                         metric to record send time
     * @return Record metadata
     */
    Single<RecordMetadata> publishRecord(KafkaOutboundMessageWrapper kafkaOutboundMessageWrapper,
                                         DistributionSummary recordSize,
                                         Timer sendTimer);

    /**
     * Dispose method that sets the kafkaProducer to null. Used by the teardown method
     */
    void dispose();
}
