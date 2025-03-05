/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.utils.parser.Json;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;

import java.util.Objects;

/**
 * Wrapper for kafka outbound message.
 * Created by alyman on 08Nov2021
 */
public class KafkaOutboundMessageWrapper {

    private final String topicName;
    private final String kafkaMessageJson;
    private final String messageType;
    private final long pauseDuration;
    private final PartitionGroupConfiguration partitionGroupConfiguration;
    private final String callingAppName;
    private final long totalMessageSize;
    private final String messageSizeBucket;

    /**
     * Instantiates a new Kafka outbound message wrapper.
     *
     * @param topicName                     the topic name
     * @param kafkaMessageJson              the kafka message json
     * @param messageType                   the message type
     */
    @Deprecated
    public KafkaOutboundMessageWrapper(String topicName, String kafkaMessageJson, String messageType) {
        this.topicName = topicName;
        this.kafkaMessageJson = kafkaMessageJson;
        this.messageType = messageType;
        this.pauseDuration = 0;
        this.partitionGroupConfiguration = new PartitionGroupConfiguration();
        this.callingAppName = "";
        this.totalMessageSize = 0L;
        this.messageSizeBucket = "";
    }

    /**
     * Instantiates a new Kafka outbound message wrapper with a specified pause duration.
     *
     * @param topicName                     the topic name
     * @param kafkaMessageJson              the kafka message json
     * @param messageType                   the message type
     * @param pauseDuration                 Duration in seconds to pause the message before publishing
     * @param partitionGroupConfiguration   the partition group configuration
     * @param callingAppName                the app that producing the message
     * @param totalMessageSize              the total message size including presigned url
     * @param messageSizeBucket             the message size bucket based on totalMessageSize
     */
    public KafkaOutboundMessageWrapper(String topicName, String kafkaMessageJson, String messageType,
                                       long pauseDuration, PartitionGroupConfiguration partitionGroupConfiguration,
                                       String callingAppName, long totalMessageSize, String messageSizeBucket) {
        this.topicName = topicName;
        this.kafkaMessageJson = kafkaMessageJson;
        this.messageType = messageType;
        this.pauseDuration = pauseDuration;
        this.partitionGroupConfiguration = Objects.isNull(partitionGroupConfiguration)
                ? new PartitionGroupConfiguration()
                : partitionGroupConfiguration;
        this.callingAppName = Objects.requireNonNullElse(callingAppName, "unknown");
        this.totalMessageSize = totalMessageSize;
        this.messageSizeBucket = messageSizeBucket;
    }

    /**
     * Gets topic name.
     *
     * @return the topic name
     */
    public String getTopicName() {
        return topicName;
    }

    /**
     * Gets kafka message json.
     *
     * @return the kafka message json
     */
    public String getKafkaMessageJson() {
        return kafkaMessageJson;
    }

    /**
     * Gets message type.
     *
     * @return the message type
     */
    public String getMessageType() {
        return messageType;
    }

    public long getPauseDuration() {
        return pauseDuration;
    }

    public KafkaProducerRecord<Object, String> toProducerRecord() {
        return KafkaProducerRecord.create(topicName, Json.encode(partitionGroupConfiguration).get(), kafkaMessageJson);
    }

    public PartitionGroupConfiguration getPartitionGroupConfiguration() {
        return partitionGroupConfiguration;
    }

    public String getCallingAppName() {
        return callingAppName;
    }

    /**
     * Gets total message size.
     *
     * @return the total message size
     */
    public long getTotalMessageSize() {
        return totalMessageSize;
    }

    /**
     * Gets message size bucket.
     *
     * @return the message size bucket
     */
    public String getMessageSizeBucket() {
        return messageSizeBucket;
    }
}
