/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import io.reactivex.Completable;

public interface TLKafkaProducer {

    /**
     * Creates the kafka producer object.
     *
     * @return completable
     */
    Completable createKafkaProducer();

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
