/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.parallelconsumer;

import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import io.vertx.kafka.client.common.TopicPartition;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Class for holding information for an incoming message.
 * <p>
 * Created on 23JUL2025 by Alex Stucki
 */
public class MessageHolder {

    private final KafkaConsumerRecord<String, String> consumerRecord;
    private final Set<TLMessageProcessor> messageProcessors;
    private List<KafkaOutboundMessageWrapper> outgoingMessages;
    private MessageAdapter messageAdapter;
    private int currentRetryCount;

    /**
     * Constructor of Message Holder wrapper around given Kafka consumer record.
     *
     * @param consumerRecord Kafka consumer record to wrap in Message Holder
     */
    public MessageHolder(KafkaConsumerRecord<String, String> consumerRecord) {
        this.consumerRecord = consumerRecord;
        this.messageProcessors = new HashSet<>();
        this.outgoingMessages = new ArrayList<>();
        this.currentRetryCount = 0;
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

    public List<KafkaOutboundMessageWrapper> getOutgoingMessages() {
        return outgoingMessages;
    }

    public void setOutgoingMessages(List<KafkaOutboundMessageWrapper> outgoingMessages) {
        this.outgoingMessages = outgoingMessages;
    }

    public MessageHolder withOutgoingMessages(List<KafkaOutboundMessageWrapper> outgoingMessages) {
        this.outgoingMessages = outgoingMessages;
        return this;
    }

    public Pair<String, String> getMessageProcessingIdTypePair() {
        return Pair.of(messageAdapter.getMessageProcessingId(), messageAdapter.getMessageType());
    }

    /**
     * Get messageProcessingId for the wrapped message if available in the message adapter.
     *
     * @return Optional of message processing id from message adapter.
     */
    public Optional<String> getMessageProcessingId() {
        return Optional.ofNullable(messageAdapter).map(MessageAdapter::getMessageProcessingId);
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

    /**
     * Get the current retry count for this message
     *
     * @return Current retry count for processing this message.
     */
    public int getCurrentRetryCount() {
        return this.currentRetryCount;
    }

    /**
     * Increment the current retry count for this message and return the new value.
     *
     * @return Current retry count for processing this message, after incrementing for a new retry.
     */
    public int incrementCurrentRetryCount() {
        return ++this.currentRetryCount;
    }
}
