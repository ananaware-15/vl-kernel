/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.sqs;

import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.kafka.common.record.TimestampType;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SizeBasedWorkQueueManager.MPF_TOTAL_MESSAGE_SIZE_HEADER;

/**
 * SQS message structure used by MPF. Serializable form of a corresponding KafkaConsumerRecord
 * Created by jpowell on 22Jan2024
 */
public class MPFSqsMessage {
    private String key;
    private String value;
    private Map<String, String> headers;
    private String topic;
    private int partition;
    private long offset;
    private long timestamp;
    private TimestampType timestampType;
    private static final List<String> RETAINED_HEADERS = List.of(MPF_TOTAL_MESSAGE_SIZE_HEADER);

    /**
     * Default constructor to allow for serialization
     */
    public MPFSqsMessage() {}

    /**
     * Constructor for MPFSqsMessage, converted from a KafkaConsumerRecord.
     *
     * @param kafkaConsumerRecord Kafka consumer record to backoff and retry as an SQS message.
     */
    public MPFSqsMessage(KafkaConsumerRecord<String, String> kafkaConsumerRecord) {
        this.key = kafkaConsumerRecord.key();
        this.value = kafkaConsumerRecord.value();
        this.topic = kafkaConsumerRecord.topic();
        this.partition = kafkaConsumerRecord.partition();
        this.offset = kafkaConsumerRecord.offset();
        this.timestamp = kafkaConsumerRecord.timestamp();
        this.timestampType = kafkaConsumerRecord.timestampType();
        this.headers = new ConcurrentHashMap<>();
        kafkaConsumerRecord.headers().stream().filter(header -> RETAINED_HEADERS.contains(header.key()))
                .forEach(header -> headers.put(header.key(), new String(header.value().getBytes())));
    }

    /**
     * Gets key
     *
     * @return key
     */
    public String getKey() {
        return key;
    }

    /**
     * Sets key
     *
     * @param key key of corresponding kafka consumer record
     */
    public void setKey(String key) {
        this.key = key;
    }

    /**
     * Sets key and returns this object
     *
     * @param key key of corresponding kafka consumer record
     * @return this SQS message
     */
    public MPFSqsMessage withKey(String key) {
        this.key = key;
        return this;
    }

    /**
     * Gets value
     *
     * @return value
     */
    public String getValue() {
        return value;
    }

    /**
     * Sets value
     *
     * @param value JSON-encoded kafka message
     */
    public void setValue(String value) {
        this.value = value;
    }

    /**
     * Sets value and returns this object
     *
     * @param value JSON-encoded kafka message
     * @return this SQS message
     */
    public MPFSqsMessage withValue(String value) {
        this.value = value;
        return this;
    }

    /**
     * Gets headers
     *
     * @return headers
     */
    public Map<String, String> getHeaders() {
        return headers;
    }

    /**
     * Sets headers
     *
     * @param headers Map of Kafka header values
     */
    public void setHeaders(Map<String, String> headers) {
        this.headers = headers;
    }

    /**
     * Sets headers and returns this object
     *
     * @param headers Map of Kafka header values
     * @return this SQS message
     */
    public MPFSqsMessage withHeaders(Map<String, String> headers) {
        this.headers = headers;
        return this;
    }

    /**
     * Gets topic
     *
     * @return topic
     */
    public String getTopic() {
        return topic;
    }

    /**
     * Sets topic
     *
     * @param topic Kafka topic that the corresponding record was consumed from.
     */
    public void setTopic(String topic) {
        this.topic = topic;
    }

    /**
     * Sets topic return this object
     *
     * @param topic Kafka topic that the corresponding record was consumed from.
     * @return this SQS message
     */
    public MPFSqsMessage withTopic(String topic) {
        this.topic = topic;
        return this;
    }

    /**
     * Gets partition
     *
     * @return partition
     */
    public int getPartition() {
        return partition;
    }

    /**
     * Sets partition
     *
     * @param partition Topic partition number that the corresponding kafka record was consumed from.
     */
    public void setPartition(int partition) {
        this.partition = partition;
    }

    /**
     * Sets partition and returns this object.
     *
     * @param partition Topic partition number that the corresponding kafka record was consumed from.
     * @return This SQS message
     */
    public MPFSqsMessage withPartition(int partition) {
        this.partition = partition;
        return this;
    }

    /**
     * Gets offset
     *
     * @return offset
     */
    public long getOffset() {
        return offset;
    }

    /**
     * Sets offset
     *
     * @param offset partition offset that the corresponding kafka record was consumed from.
     */
    public void setOffset(long offset) {
        this.offset = offset;
    }

    /**
     * Sets offset and returns this object.
     *
     * @param offset Partition offset that the corresponding kafka record was consumed from.
     * @return This SQS message
     */
    public MPFSqsMessage withOffset(long offset) {
        this.offset = offset;
        return this;
    }

    /**
     * Gets timestamp
     *
     * @return timestamp
     */
    public long getTimestamp() {
        return timestamp;
    }

    /**
     * Sets timestamp
     *
     * @param timestamp Timestamp of corresponding kafka consumer record
     */
    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    /**
     * Sets timestamp and returns this object.
     *
     * @param timestamp Timestamp of corresponding kafka consumer record.
     * @return This SQS message
     */
    public MPFSqsMessage withTimestamp(long timestamp) {
        this.timestamp = timestamp;
        return this;
    }

    /**
     * Gets timestamp type
     *
     * @return timestamp type
     */
    public TimestampType getTimestampType() {
        return timestampType;
    }

    /**
     * Sets timestamp type
     *
     * @param timestampType type of timestamp
     */
    public void setTimestampType(TimestampType timestampType) {
        this.timestampType = timestampType;
    }

    /**
     * Sets timestamp type and returns this object
     *
     * @param timestampType type of timestamp
     * @return This SQS message
     */
    public MPFSqsMessage withTimestampType(TimestampType timestampType) {
        this.timestampType = timestampType;
        return this;
    }
}