/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.MessagePipeline;
import com.tracelink.dnp.sdk.MpfConsumerGoodies;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.consume.MPFConsumer.MPFConsumerConfig;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import io.reactivex.Completable;
import io.vertx.reactivex.core.Vertx;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * The class for message pipeline
 *
 */
public class TLMessagePipeline {

    private Vertx vertx;
    private ModuleContext moduleContext;
    private MessagePipeline config;
    private ContextLogger contextLogger;
    private String name;
    private int numberOfConsumers;
    private long shutdownCheckMaxWaitingTime;
    private MPFConsumerConfig consumerConfig;
    // List of mpfConsumers
    private List<MPFConsumer> mpfConsumers;
    private MpfConsumerGoodies goodies;
    // a 30 second buffer
    private static final int SHUTDOWN_WAIT_BUFFER_MS = 30 * 60 * 1000;

    /**
     * The constructor for TLMessagePipeline
     * @param vertx                     - vertx
     * @param moduleContext             - module context
     * @param config                    - MessagePipeline config
     * @param deadletterQueueTopicName  - the deadletter queue topic name
     * @param contextLogger             - context logger
     * @param goodies       - good stuff
     */
    public TLMessagePipeline(Vertx vertx, ModuleContext moduleContext,
                             MessagePipeline config, String deadletterQueueTopicName,
                             ContextLogger contextLogger, MpfConsumerGoodies goodies) {
        this.vertx = vertx;
        this.moduleContext = moduleContext;
        this.config = config;
        this.contextLogger = contextLogger;
        this.name = config.getMessagePipelineName();
        //TODO Message pipeline is in scope of app,
        // number of consumers need to be divided by the number of modules
        this.numberOfConsumers = config.getNumberOfConsumers();
        this.consumerConfig = createMPFConsumerConfig(config, deadletterQueueTopicName);
        this.shutdownCheckMaxWaitingTime = consumerConfig.getConsumerPollIntervalMs()
                + consumerConfig.getMaxMessageProcessingTimeInMins() * 60 * 1000
                + SHUTDOWN_WAIT_BUFFER_MS;
        this.mpfConsumers = new ArrayList<>();
        this.goodies = goodies;
    }

    private MPFConsumerConfig createMPFConsumerConfig(MessagePipeline config, String deadletterQueueTopicName) {
        Set<String> kafkaTopics = config
                .getTopicsToPoll()
                .stream()
                .map(TLMPFKafkaUtils::convertMPFTopicFQNToKafkaTopic)
                .collect(Collectors.toSet());

        return new MPFConsumerConfig()
                .withConsumerMaxPollRecords(config.getConsumerMaxPollRecords())
                .withConsumerPollIntervalMs(config.getConsumerPollIntervalMs())
                .withMaxMessageProcessingTimeInMins(config.getMaxMessageProcessingTimeInMins())
                .withConsumerGroupName(this.name)
                .withTopicsToPoll(kafkaTopics)
                .withDeadletterQueueTopicName(deadletterQueueTopicName);
    }

    /**
     * The method to start message pipeline
     * @return  Completable
     */
    public Completable start() {
        contextLogger.debug("Message pipeline config: {}", config);
        contextLogger.debug("Consumer config: {}", consumerConfig);
        for (int i = 0; i < numberOfConsumers; i++) {
            mpfConsumers.add(new MPFConsumer(vertx, moduleContext, contextLogger, consumerConfig, goodies));
        }

        return startPolls();
    }

    /**
     * The method to shutdown message pipeline
     * @return  Completable
     */
    public Completable shutdown() {

        return stopPolls()
                .timeout(shutdownCheckMaxWaitingTime, TimeUnit.MILLISECONDS)
                .doOnComplete(() -> {
                    contextLogger.info("Successfully shutdown the message pipeline.");
                })
                .doOnError(err -> {
                    contextLogger.error("Fail to shutdown the message pipeline", err);
                });
    }

    private Completable startPolls() {

        List<Completable> consumerStarts = mpfConsumers.stream()
                .map(MPFConsumer::startPoll)
                .collect(Collectors.toList());

        return Completable.merge(consumerStarts);
    }



    private Completable stopPolls() {

        List<Completable> consumerStops = mpfConsumers.stream()
                .map(MPFConsumer::stopPoll)
                .collect(Collectors.toList());

        return Completable.merge(consumerStops);
    }


    public String getName() {
        return name;
    }


    public MessagePipeline getConfig() {
        return config;
    }
}
