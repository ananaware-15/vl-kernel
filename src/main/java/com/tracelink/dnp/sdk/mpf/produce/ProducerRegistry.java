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

import java.util.Map;

/**
 * The class for ProducerRegistry
 */
public class ProducerRegistry {
    private KafkaProducer kafkaProducer;
    private volatile boolean initialized = false;

    private ProducerRegistry() {}

    public static ProducerRegistry getInstance() {
        return ProducerRegistryInner.INSTANCE;
    }

    /**
     * The method to initialize the  ProducerRegistry
     * @param vertx - vertx
     */
    public synchronized void init(Vertx vertx) {
        // This is one time thing, we don't want it proceed if not succeed,
        // so using blocking get here
        String bootstrapServerAddress = AWSKafkaUtil.getInstance()
                .getBootstrapServerAddresses().blockingGet();

        TLKafkaProducerConfig kafkaProducerConfig = TLKafkaProducerConfig.builder()
                .withBootstrapServers(bootstrapServerAddress)
                .withRetries(3)
                .withTransactionalId()
                .build();

        // TODO Refactor configs
        Map<String, String> producerConfigs = kafkaProducerConfig.toMap();
        producerConfigs.put("security.protocol", "SSL");
        producerConfigs.put("metadata.broker-list", bootstrapServerAddress);
        kafkaProducer = KafkaProducer.create(vertx, producerConfigs);
        kafkaProducer.initTransactions();
        initialized = true;
    }

    /**
     * The method to get a KafkaProducer
     * @return  a Vertx KafkaProducer
     */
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

    /**
     * Determines whether the registry is initialized or not.
     *
     * @return true if initialized, false otherwise.
     */
    public boolean isInitialized() {
        return initialized;
    }

    /**
     * Closes the kafka producer and sets initialized flag to false.
     */
    protected void deInit(){
        kafkaProducer.close();
        initialized = false;
    }
}
