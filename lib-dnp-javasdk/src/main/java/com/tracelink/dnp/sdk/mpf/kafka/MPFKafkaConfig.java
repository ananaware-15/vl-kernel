/*
 *  Copyright (C) 2021. TraceLink Inc.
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
    private Boolean isBatchProcessingEnabled;
    private int consumerPollIntervalMs;
    private int consumerMaxPollRecords;
    private int batchMaxSize;
    private int batchIntervalMillisec;
    private int trackerPauseSize;
    private int maxMessageProcessingTimeInMins;
    private String consumerGroupName;
    private Set<String> topicsToPoll;
    private String deadletterQueueTopicName;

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

    public int getBatchMaxSize() {
        return batchMaxSize;
    }

    public MPFKafkaConfig withBatchMaxSize(int batchMaxSize) {
        this.batchMaxSize = batchMaxSize;
        return this;
    }

    public int getBatchIntervalMillisec() {
        return batchIntervalMillisec;
    }

    public MPFKafkaConfig withBatchIntervalMillisec(int batchIntervalMillisec) {
        this.batchIntervalMillisec = batchIntervalMillisec;
        return this;
    }

    public Boolean getIsBatchProcessingEnabled() {
        return isBatchProcessingEnabled;
    }

    public MPFKafkaConfig withIsBatchProcessingEnabled(Boolean isBatchProcessingEnabled) {
        this.isBatchProcessingEnabled = isBatchProcessingEnabled;
        return this;
    }

    public int getTrackerPauseSize() {
        return trackerPauseSize;
    }

    public MPFKafkaConfig withTrackerPauseSize(int trackerPauseSize) {
        this.trackerPauseSize = trackerPauseSize;
        return this;
    }


    @Override
    public String toString() {
        return Json.encode(this).orElse("InvalidConfig");
    }
}
