/*
 *  Copyright (C) 2024. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.TLMessageFlowState;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PayloadWrapper;
import com.tracelink.dnp.utils.parser.Json;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Objects;
import java.util.Optional;

import static com.tracelink.kafka.client.util.TLMPFKafkaUtils.convertKafkaTopicToMPFTopicFQN;

/**
 * Single Message implementation for passing messages to v2 message handlers.
 * Created by itopping on 13Dec2021
 *
 * @param <T> the type parameter
 */
public class PayloadWrapperImpl<T extends TLObject> implements PayloadWrapper<T> {
    T decodedPayload;
    Message message;
    ResponseType responseType;
    MessageError messageError;
    long totalMessageSize;
    long totalMessagePayloadSize;
    ContextLogger contextLogger;

    /**
     * Constructor
     *
     * @param message Message
     * @param payload Decoded payload for the message
     */
    public PayloadWrapperImpl(Message message, T payload) {
        this(message, payload, null);
    }

    /**
     * Constructor with context logger passed in
     *
     * @param message       Message
     * @param payload       Decoded payload for the message
     * @param contextLogger Context logger
     */
    public PayloadWrapperImpl(Message message, T payload, ContextLogger contextLogger) {
        this.message = message;
        this.contextLogger = contextLogger;
        decodedPayload = payload;
        responseType = ResponseType.SUCCESS;
        messageError = message.getMessageError();
        estimateAndSetMessageSizes();
    }

    /**
     * Constructor to make a message for errors/timeouts
     *
     * @param message      Message
     * @param payload      Decoded payload for the message
     * @param responseType Type of the incoming response message
     * @param messageError Error for the incoming response message
     */
    public PayloadWrapperImpl(Message message, T payload, ResponseType responseType,
                              MessageError messageError) {
        this.message = message;
        decodedPayload = payload;
        this.responseType = responseType;
        this.messageError = messageError;
        estimateAndSetMessageSizes();
    }

    public Message getMessage() {
        return message;
    }

    /**
     * Estimate the current totalMessageSize and totalMessagePayload and set for retrieval from the payload wrapper.
     */
    private void estimateAndSetMessageSizes() {
        int decodedPayloadLength = getEncodedLengthOrFallback(decodedPayload, message.getPayload());
        this.totalMessageSize =
                (message.getTotalMessageSize() - StringUtils.length(message.getPayload())) + decodedPayloadLength;
        int messageLength = getEncodedLengthOrFallback(message, "");
        this.totalMessagePayloadSize =
                (message.getTotalMessageSize() - messageLength)
                        + decodedPayloadLength;
    }

    /**
     * Returns the encoded JSON string length for the given value.
     * If encoding fails, falls back to the length of the provided fallback value.
     *
     * @param value value to encode
     * @param fallbackValue fallback string used when encoding fails
     * @return encoded length or fallback length
     */
    private int getEncodedLengthOrFallback(Object value, String fallbackValue) {
        return Json.encode(value)
                .map(StringUtils::length)
                .getOrElseGet(ex -> {
                    if (Objects.nonNull(contextLogger)) {
                        contextLogger.warn("Failed to encode decoded payload while estimating message sizes. "
                                + "Falling back to original payload length.", ex);
                    }
                    return StringUtils.length(fallbackValue);
                });
    }

    @Override
    public T getPayload() {
        return decodedPayload;
    }

    @Override
    public String getMessageType() {
        return message.getMessageType();
    }

    @Override
    public String getStepName() {
        return message.getStepName();
    }

    @Override
    public String getPublishingAppName() {
        return message.getContext().getHeaders().getContext().getAppName();
    }

    @Override
    public long getPublishedTime() {
        return message.getMessagePublishedTime();
    }

    @Override
    public long getMessageProcessingStartedTime() {
        return message.getMessageProcessingStartedTime();
    }

    @Override
    public long getTotalMessageSize() {
        return totalMessageSize;
    }

    @Override
    public long getTotalMessagePayloadSize() {
        return totalMessagePayloadSize;
    }

    @Override
    public ResponseType getResponseType() {
        return responseType;
    }

    @Override
    public MessageError getMessageError() {
        return messageError;
    }

    @Override
    public String getRequestId() {
        throw new NotImplementedException("Scatter/Gather not yet implemented");
    }

    @Override
    public String getRequestMessageType() {
        throw new NotImplementedException("Scatter/Gather not yet implemented");
    }

    @Override
    public MessageRetrialConfiguration getRetryConfiguration() {
        return message.getRetrialConfiguration();
    }

    @Override
    public String getPayloadSchemaName() {
        return message.getPayloadSchemaName();
    }

    @Override
    public String getMessageService() {
        return message.getMessageService();
    }

    @Override
    public String getOriginatingTLRegion() {
        return message.getOriginatingTLRegion();
    }

    @Override
    public String getDestinationTLRegion() {
        return message.getDestinationTLRegion();
    }

    @Override
    public boolean isPaused() {
        return message.isPaused();
    }

    @Override
    public int getConsumedFromPartition() {
        return message.getConsumedFromPartition();
    }

    @Override
    public String getPublishedToPartitionGroup() {
        return message.getPublishedToPartitionGroup();
    }

    @Override
    public String getConsumedFromTopic() {
        return convertKafkaTopicToMPFTopicFQN(message.getConsumedFromTopic());
    }

    @Override
    public PartitionGroupConfiguration getPartitionGroupConfiguration() {
        return Optional.ofNullable(message.getPartitionGroupConfiguration())
                .map(config -> new PartitionGroupConfiguration()
                        .withPartitionGroupName(config.getPartitionGroupName())
                        .withPartitionKey(config.getPartitionKey())
                        .withResponsePartitionGroupName(config.getResponsePartitionGroupName())
                        .withResponsePartitionKey(config.getResponsePartitionKey())
                        .withFailOnInvalidPartitionGroup(config.getFailOnInvalidPartitionGroup()))
                .orElse(null);
    }

    @Override
    public boolean hasCaller() {
        return message.getMessageClass().isRequest
                ? !message.getStack().isEmpty()
                : message.getStack().size() > 1;
    }

    @Override
    public String getCallingApplicationName() {
        return message.getContext().getHeaders().getContext().getAppName();
    }

    @Override
    public Pair<String, String> getCurrentMessageFlowState() {
        TLMessageFlowState state = message.getMessageFlow();
        return Objects.isNull(state) ? Pair.of("", "")
                : Pair.of(state.getCurrentBaseState(), state.getCurrentSubState());
    }

    @Override
    public String getTransactionObjectId() {
        return message.getTransactionObjectId();
    }


    /**
     * Sets transaction object id.
     *
     * @param id the id
     */
    public void setTransactionObjectId(String id) {
        message.setTransactionObjectId(id);
    }

}
