/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.produce;

import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.kafka.client.config.TLKafkaProducerConfig;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.MPF_CUSTOM_PARTITIONER_CLASSPATH;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.PARTITIONER_CLASS;

/**
 * The class for ProducerRegistry
 */
public class ProducerRegistry {
    private volatile KafkaProducer<Object, String> kafkaProducer;
    private final Object kafkaProducerLock = new Object();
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
    public Single<KafkaProducer<Object, String>> getKafkaProducer() {
        if (!initialized) {
            throw new IllegalStateException("ProducerRegistry not initialized");
        } else {
            if (kafkaProducer == null) {
                synchronized (kafkaProducerLock) {
                    //We are doing the null check a second time inside the synchronized to ensure that any threads that
                    //check this at the same time don't accidentally make the producer a second time once the lock
                    //frees up.
                    if (kafkaProducer == null) {
                        return getBootStrapServerAddress()
                                .map(address -> {
                                    TLKafkaProducerConfig kafkaProducerConfig = TLKafkaProducerConfig.builder()
                                            .withBootstrapServers(bootstrapServerAddress)
                                            .withRetries(3)
                                            .withIsLocal(PropertiesUtils.isLocal())
                                            .build();

                                    Map<String, String> configMap = kafkaProducerConfig.toMap();
                                    configMap.put(PARTITIONER_CLASS, MPF_CUSTOM_PARTITIONER_CLASSPATH);

                                    kafkaProducer = KafkaProducer.create(vertx, configMap);
                                    return kafkaProducer;
                                })
                                // Allow potential for new url in case of failure due to invalid url.
                                .doOnError(err -> bootstrapServerAddress = null);
                    }
                }
            }

            return Single.just(kafkaProducer);
        }
    }

    private Single<String> getBootStrapServerAddress() {
        if (StringUtils.isEmpty(bootstrapServerAddress)) {
            return MPFConfigRetriever.getInstance()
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
