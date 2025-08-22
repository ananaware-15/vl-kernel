/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;

import java.util.HashSet;
import java.util.Set;

/**
 * Class for holding information for an incoming message.
 *
 * Created on 23JUL2025 by ALex Stucki
 */
public class MessageHolder {

    private final KafkaConsumerRecord<String, String> consumerRecord;
    private final Set<TLMessageProcessor> messageProcessors;
    private MessageAdapter messageAdapter;

    public MessageHolder(KafkaConsumerRecord<String, String> consumerRecord) {
        this.consumerRecord = consumerRecord;
        this.messageProcessors = new HashSet<>();
    }

    public Set<TLMessageProcessor> getHandlers() {
        return messageProcessors;
    }

    public void setHandlers(Set<TLMessageProcessor> handlers) {
        messageProcessors.addAll(handlers);
    }

    public MessageHolder withHandlers(Set<TLMessageProcessor> handlers) {
        messageProcessors.addAll(handlers);
        return this;
    }

    public Pair<String, String> getMessageProcessingIdTypePair() {
        return Pair.of(messageAdapter.getMessageProcessingId(), messageAdapter.getMessageType());
    }

    public KafkaConsumerRecord<String, String> getConsumerRecord() {
        return consumerRecord;
    }

    /**
     * Get topic of wrapped consumer record.
     *
     * @return Kafka consumer record topic
     */
    public String topic() {
        return consumerRecord.topic();
    }

    /**
     * Get partition of wrapped consumer record.
     *
     * @return Kafka consumer record partition
     */
    public int partition() {
        return consumerRecord.partition();
    }

    /**
     * Get offset of wrapped consumer record.
     *
     * @return Kafka consumer record offset
     */
    public long offset() {
        return consumerRecord.offset();
    }

    public MessageAdapter getMessageAdapter() {
        return messageAdapter;
    }

    public MessageHolder withMessageAdapter(MessageAdapter messageAdapter) {
        this.messageAdapter = messageAdapter;
        return this;
    }

    public TopicPartition getTopicPartition() {
        return new TopicPartition(consumerRecord.topic(), consumerRecord.partition());
    }
}
