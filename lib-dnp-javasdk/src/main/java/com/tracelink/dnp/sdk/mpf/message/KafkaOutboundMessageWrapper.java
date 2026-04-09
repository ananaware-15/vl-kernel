/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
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
    private final String targetApplication;
    private final MPFS3TagFile mpfS3TagFile;
    private final String s3MessageKey;

    /**
     * Instantiates a new Kafka outbound message wrapper
     *
     * @param builder Builder instance
     */
    private KafkaOutboundMessageWrapper(Builder builder) {
        topicName = builder.topicName;
        kafkaMessageJson = builder.kafkaMessageJson;
        messageType = builder.messageType;
        pauseDuration = builder.pauseDuration;
        partitionGroupConfiguration = Objects.isNull(builder.partitionGroupConfiguration)
                ? new PartitionGroupConfiguration()
                : builder.partitionGroupConfiguration;
        callingAppName = Objects.requireNonNullElse(builder.callingAppName, "unknown");
        totalMessageSize = builder.totalMessageSize;
        messageSizeBucket = builder.messageSizeBucket;
        targetApplication = builder.targetApplication;
        mpfS3TagFile = builder.mpfS3TagFile;
        s3MessageKey = builder.s3MessageKey;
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

    /**
     * Gets the target application
     *
     * @return the target application
     */
    public String getTargetApplication() {
        return targetApplication;
    }

    /**
     * Get the MPF S3 Tag File.
     *
     * @return the MPF S3 Tag File
     */
    public MPFS3TagFile getMpfS3TagFile() {
        return mpfS3TagFile;
    }

    /**
     * Get the S3 Message Key
     *
     * @return String key
     */
    public String getS3MessageKey() {
        return s3MessageKey;
    }

    /**
     * Creates a copy of this wrapper with an updated Kafka Message JSON string.
     * Useful for injecting OpenTelemetry trace IDs after payload generation.
     *
     * @param newKafkaMessageJson The updated JSON string
     * @return A new KafkaOutboundMessageWrapper instance
     */
    public KafkaOutboundMessageWrapper withKafkaMessageJson(String newKafkaMessageJson) {
        return builder()
                .withTopicName(this.topicName)
                .withKafkaMessageJson(newKafkaMessageJson)
                .withMessageType(this.messageType)
                .withPauseDuration(this.pauseDuration)
                .withPartitionGroupConfiguration(this.partitionGroupConfiguration)
                .withCallingAppName(this.callingAppName)
                .withTotalMessageSize(this.totalMessageSize)
                .withMessageSizeBucket(this.messageSizeBucket)
                .withTargetApplication(this.targetApplication)
                .withMpfS3TagFile(this.mpfS3TagFile)
                .withS3MessageKey(this.s3MessageKey)
                .build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String topicName;
        private String kafkaMessageJson;
        private String messageType;
        private long pauseDuration;
        private PartitionGroupConfiguration partitionGroupConfiguration;
        private String callingAppName;
        private long totalMessageSize;
        private String messageSizeBucket;
        private String targetApplication;
        private MPFS3TagFile mpfS3TagFile;
        private String s3MessageKey;

        public Builder withTopicName(String topicName) {
            this.topicName = topicName;
            return this;
        }

        public Builder withKafkaMessageJson(String kafkaMessageJson) {
            this.kafkaMessageJson = kafkaMessageJson;
            return this;
        }

        public Builder withMessageType(String messageType) {
            this.messageType = messageType;
            return this;
        }

        public Builder withPauseDuration(long pauseDuration) {
            this.pauseDuration = pauseDuration;
            return this;
        }

        public Builder withPartitionGroupConfiguration(PartitionGroupConfiguration partitionGroupConfiguration) {
            this.partitionGroupConfiguration = partitionGroupConfiguration;
            return this;
        }

        public Builder withCallingAppName(String callingAppName) {
            this.callingAppName = callingAppName;
            return this;
        }

        public Builder withTotalMessageSize(long totalMessageSize) {
            this.totalMessageSize = totalMessageSize;
            return this;
        }

        public Builder withMessageSizeBucket(String messageSizeBucket) {
            this.messageSizeBucket = messageSizeBucket;
            return this;
        }

        public Builder withTargetApplication(String targetApplication) {
            this.targetApplication = targetApplication;
            return this;
        }

        public Builder withMpfS3TagFile(MPFS3TagFile mpfS3TagFile) {
            this.mpfS3TagFile = mpfS3TagFile;
            return this;
        }

        public Builder withS3MessageKey(String s3MessageKey) {
            this.s3MessageKey = s3MessageKey;
            return this;
        }

        public KafkaOutboundMessageWrapper build() {
            return new KafkaOutboundMessageWrapper(this);
        }
    }
}
