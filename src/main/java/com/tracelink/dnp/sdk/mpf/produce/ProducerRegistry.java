/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.produce;

import com.tracelink.kafka.client.config.TLKafkaProducerConfig;
import com.tracelink.kafka.client.util.AWSKafkaUtil;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;

public class ProducerRegistry {
    private KafkaProducer kafkaProducer;
    private volatile boolean initialized = false;

    private ProducerRegistry() {}

    public static ProducerRegistry getInstance() {
        return ProducerRegistryInner.INSTANCE;
    }

    public synchronized void init(Vertx vertx) {
        // This is one time thing, we don't want it proceed if not succeed,
        // so using blocking get here
        String bootstrapServerAddress = AWSKafkaUtil.getInstance()
                .getBootstrapServerAddresses().blockingGet();

        TLKafkaProducerConfig kafkaProducerConfig = TLKafkaProducerConfig.builder()
                .withBootstrapServers(bootstrapServerAddress)
                .withRetries(3)
                .build();
        kafkaProducer = KafkaProducer.create(vertx, kafkaProducerConfig.toMap());
        initialized = true;
    }

    public KafkaProducer getKafkaProducer() {
        if (!initialized) {
            throw new IllegalStateException("ProducerRegistry not initialized");
        } else {
            return kafkaProducer;
        }
    }

    private static class ProducerRegistryInner {
        private static ProducerRegistry INSTANCE = new ProducerRegistry();
    }
}
