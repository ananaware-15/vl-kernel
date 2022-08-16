/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message;

import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;

/**
 * Wrapper for kafka outbound message.
 * Created by alyman on 08Nov2021
 */
public class KafkaOutboundMessageWrapper {

    private final String topicName;
    private final String kafkaMessageJson;
    private final String messageType;
    private final long pauseDuration;

    /**
     * Instantiates a new Kafka outbound message wrapper.
     *
     * @param topicName        the topic name
     * @param kafkaMessageJson the kafka message json
     * @param messageType      the message type
     */
    public KafkaOutboundMessageWrapper(String topicName, String kafkaMessageJson, String messageType) {
        this.topicName = topicName;
        this.kafkaMessageJson = kafkaMessageJson;
        this.messageType = messageType;
        this.pauseDuration = 0;
    }

    /**
     * Instantiates a new Kafka outbound message wrapper with a specified pause duration.
     *
     * @param topicName        the topic name
     * @param kafkaMessageJson the kafka message json
     * @param messageType      the message type
     * @param pauseDuration    Duration in seconds to pause the message before publishing
     */
    public KafkaOutboundMessageWrapper(String topicName, String kafkaMessageJson, String messageType,
                                       long pauseDuration) {
        this.topicName = topicName;
        this.kafkaMessageJson = kafkaMessageJson;
        this.messageType = messageType;
        this.pauseDuration = pauseDuration;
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
        return KafkaProducerRecord.create(topicName, kafkaMessageJson);
    }
}
