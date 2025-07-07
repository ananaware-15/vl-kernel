/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer.offsetmanagement;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MPFKafkaClient;
import io.vertx.reactivex.core.Vertx;

/**
 * Offset manager for batch processing enabled.
 *
 * Created by Alex Stucki on 07JUL2025
 */
public class BatchOffsetManager extends OffsetManager {

    private final int batchIntervalMillisec;
    private final int batchMaxSize;

    /**
     * Constructor.
     *
     * @param vertx             Vertx instance
     * @param consumerConfig    ParallelConsumer configuration
     * @param mpfKafkaClient    MPF Kafka Client
     * @param metricRegistry    Default Metric Registry
     * @param consumerGroupName Consumer group name
     * @param contextLogger     Context logger
     */
    public BatchOffsetManager(Vertx vertx, ParallelConsumer consumerConfig, MPFKafkaClient mpfKafkaClient, DefaultMetricRegistry metricRegistry, String consumerGroupName, ContextLogger contextLogger) {
        super(vertx, consumerConfig, mpfKafkaClient, metricRegistry, consumerGroupName, contextLogger);

        this.batchIntervalMillisec = consumerConfig.getBatchIntervalMillisec();
        this.batchMaxSize = consumerConfig.getBatchMaxSize();
    }
}
