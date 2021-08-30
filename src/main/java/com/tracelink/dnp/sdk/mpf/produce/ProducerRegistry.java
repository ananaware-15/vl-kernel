/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.produce;

import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.kafka.client.config.TLKafkaProducerConfig;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;

/**
 * The class for ProducerRegistry
 */
public class ProducerRegistry {
    private KafkaProducer kafkaProducer;
    private String bootstrapServerAddress;
    private Vertx vertx;
    private volatile boolean initialized = false;

    private ProducerRegistry() {
    }

    public static ProducerRegistry getInstance() {
        return ProducerRegistryInner.INSTANCE;
    }

    /**
     * The method to initialize the  ProducerRegistry
     *
     * @param vertx - vertx
     */
    public synchronized void init(Vertx vertx) {
        if (!initialized) {
            this.vertx = vertx;
            initialized = true;
        }
    }

    /**
     * The method to get a KafkaProducer
     *
     * @return a Vertx KafkaProducer
     */
    public synchronized Single<KafkaProducer> getKafkaProducer() {
        if (!initialized) {
            throw new IllegalStateException("ProducerRegistry not initialized");
        } else {
            if (kafkaProducer == null) {
                return getBootStrapServerAddress()
                        .map(address -> {
                            TLKafkaProducerConfig kafkaProducerConfig = TLKafkaProducerConfig.builder()
                                    .withBootstrapServers(bootstrapServerAddress)
                                    .withRetries(3)
                                    .withIsLocal(PropertiesUtils.isLocal())
                                    .build();

                            Map<String, String> producerConfigs = kafkaProducerConfig.toMap();
                            kafkaProducer = KafkaProducer.create(vertx, producerConfigs);
                            return kafkaProducer;
                        });
            } else {
                return Single.just(kafkaProducer);
            }
        }
    }

    private Single<String> getBootStrapServerAddress() {
        if (StringUtils.isEmpty(bootstrapServerAddress)) {
            return MPFConfigRetrieverRegistry.getInstance()
                    .getTlMpfConfigRetriever()
                    .getKafkaBootstrapServerAddress()
                    .map(address -> {
                        this.bootstrapServerAddress = address;
                        return address;
                    });
        } else {
            return Single.just(bootstrapServerAddress);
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
    protected synchronized void deInit() {
        if (initialized) {
            if (kafkaProducer != null) {
                kafkaProducer.close();
            }
            if (vertx != null) {
                vertx = null;
            }
            if (bootstrapServerAddress != null) {
                bootstrapServerAddress = null;
            }
            initialized = false;
        }
    }
}
