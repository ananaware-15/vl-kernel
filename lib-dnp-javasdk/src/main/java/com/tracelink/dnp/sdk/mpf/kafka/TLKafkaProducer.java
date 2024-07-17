/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import io.reactivex.Completable;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;

import java.util.List;

public interface TLKafkaProducer {

    /**
     * Creates the kafka producer object.
     *
     * @return completable
     */
    Completable createKafkaProducer();

    /**
     * Publishes the outgoing kafka messages if the list of messages is not empty.
     *
     * @param outputMessages the list of pairs of kafka topics and payloads
     * @param consumerRecord incoming consumer record
     * @param messageLogger  message logger
     * @return Completable indicating the result of publishing the message
     */
    Completable publishKafkaMessages(List<KafkaOutboundMessageWrapper> outputMessages,
                                         KafkaConsumerRecord<String, String> consumerRecord,
                                         ContextLogger messageLogger);

    /**
     * Publish a message to kafka.
     *
     * @param outboundKafkaMessage Message to publish
     * @return Completable indicating the result of publishing the message
     */
    Completable publishKafkaMessage(KafkaOutboundMessageWrapper outboundKafkaMessage);

    /**
     * Dispose method that sets the kafkaProducer to null. Used by the teardown method
     */
    void dispose();
}
