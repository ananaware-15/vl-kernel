/*
 *  Copyright (C) 2024. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.utils.parser.Json;

import java.util.Set;

/**
 * Created by alyman on 27Oct2021
 */
public class MPFKafkaConfig {
    private int consumerPollIntervalMs;
    private int consumerMaxPollRecords;
    private int batchConsumerMaxPollRecords;
    private int batchConsumerMaxConcurrentMessages;
    private int maxMessageProcessingTimeInMins;
    private String consumerGroupName;
    private Set<String> topicsToPoll;
    private String deadletterQueueTopicName;
    private boolean isBatchProcessingEnabled;

    public String getDeadletterQueueTopicName() {
        return deadletterQueueTopicName;
    }

    public MPFKafkaConfig withDeadletterQueueTopicName(String deadletterQueueTopicName) {
        this.deadletterQueueTopicName = deadletterQueueTopicName;
        return this;
    }

    public int getConsumerPollIntervalMs() {
        return consumerPollIntervalMs;
    }

    public MPFKafkaConfig withConsumerPollIntervalMs(int consumerPollIntervalMs) {
        this.consumerPollIntervalMs = consumerPollIntervalMs;
        return this;
    }

    public int getConsumerMaxPollRecords() {
        return consumerMaxPollRecords;
    }

    public MPFKafkaConfig withConsumerMaxPollRecords(int consumerMaxPollRecords) {
        this.consumerMaxPollRecords = consumerMaxPollRecords;
        return this;
    }

    public int getBatchConsumerMaxPollRecords() {
        return batchConsumerMaxPollRecords;
    }

    public MPFKafkaConfig withBatchConsumerMaxPollRecords(int batchConsumerMaxPollRecords) {
        this.batchConsumerMaxPollRecords = batchConsumerMaxPollRecords;
        return this;
    }

    public int getBatchConsumerMaxConcurrentMessages() {
        return batchConsumerMaxConcurrentMessages;
    }

    public MPFKafkaConfig withBatchConsumerMaxConcurrentMessages(int batchConsumerMaxConcurrentMessages) {
        this.batchConsumerMaxConcurrentMessages = batchConsumerMaxConcurrentMessages;
        return this;
    }

    public int getMaxMessageProcessingTimeInMins() {
        return maxMessageProcessingTimeInMins;
    }

    public MPFKafkaConfig withMaxMessageProcessingTimeInMins(int maxMessageProcessingTimeInMins) {
        this.maxMessageProcessingTimeInMins = maxMessageProcessingTimeInMins;
        return this;
    }


    public String getConsumerGroupName() {
        return consumerGroupName;
    }

    public MPFKafkaConfig withConsumerGroupName(String consumerGroupName) {
        this.consumerGroupName = consumerGroupName;
        return this;
    }


    public Set<String> getTopicsToPoll() {
        return topicsToPoll;
    }

    public MPFKafkaConfig withTopicsToPoll(Set<String> topicsToPoll) {
        this.topicsToPoll = topicsToPoll;
        return this;
    }

    public boolean isBatchProcessingEnabled() {
        return isBatchProcessingEnabled;
    }

    public MPFKafkaConfig withBatchProcessingEnabled(boolean isBatchProcessing) {
        this.isBatchProcessingEnabled = isBatchProcessing;
        return this;
    }

    @Override
    public String toString() {
        return Json.encode(this).orElse("InvalidConfig");
    }
}
