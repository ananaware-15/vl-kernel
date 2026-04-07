/*
 *  Copyright (C) 2024. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.PayloadWrapper;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.annotations.PolyglotHostObject;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnum;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnumValue;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.parser.Json;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Objects;

import static com.tracelink.kafka.client.util.TLMPFKafkaUtils.convertKafkaTopicToMPFTopicFQN;

/**
 * Single Message implementation for passing messages to v2 message handlers.
 * Created by itopping on 13Dec2021
 */
@JsClass(displayName = "PayloadWrapper")
@PolyglotHostObject
public class PayloadWrapperImplJs {
    private final Message message;
    private final PayloadWrapper.ResponseType responseType;
    private final MessageErrorJs messageError;
    private final GenericTLObject jsPayload;
    private final PolyglotInterop interop;
    private ContextLogger contextLogger;
    private long totalMessageSize;
    private long totalMessagePayloadSize;
    PartitionGroupConfigurationJs partitionGroupConfiguration;

    /**
     * Constructor
     *
     * @param message Message
     * @param payload Decoded payload for the message
     * @param interop Polyglot interoperability
     */
    public PayloadWrapperImplJs(Message message, TLObject payload, PolyglotInterop interop) {
        this(message, payload, interop, null);
    }

    /**
     * Constructor
     *
     * @param message       Message
     * @param payload       Decoded payload for the message
     * @param interop       Polyglot interoperability
     * @param contextLogger Context logger
     */
    public PayloadWrapperImplJs(Message message, TLObject payload, PolyglotInterop interop,
                                ContextLogger contextLogger) {
        this.message = message;
        this.jsPayload = (GenericTLObject) payload;
        this.interop = interop;
        this.contextLogger = contextLogger;
        this.responseType = PayloadWrapper.ResponseType.SUCCESS;
        this.messageError = Objects.nonNull(message.getMessageError())
                ? new MessageErrorJs(message.getMessageError())
                : new MessageErrorJs();
        estimateAndSetMessageSizes();
        initPartitionGroupConfig(message);
    }

    /**
     * Constructor to make a message for errors/timeouts
     *
     * @param message      Message
     * @param payload      Decoded payload for the message
     * @param responseType Type of the incoming response message
     * @param messageError Error for the incoming response message
     * @param interop      Polyglot interoperability
     */
    public PayloadWrapperImplJs(Message message,
                                TLObject payload,
                                PayloadWrapper.ResponseType responseType,
                                MessageError messageError,
                                PolyglotInterop interop) {
        this.message = message;
        this.jsPayload = (GenericTLObject) payload;
        this.interop = interop;
        this.responseType = responseType;
        this.messageError = Objects.nonNull(messageError)
                ? new MessageErrorJs(messageError)
                : new MessageErrorJs();
        estimateAndSetMessageSizes();
        initPartitionGroupConfig(message);
    }

    /**
     * Estimate the current totalMessageSize and totalMessagePayload and set for retrieval from the payload wrapper.
     */
    private void estimateAndSetMessageSizes() {
        int decodedPayloadLength = getEncodedLengthOrFallback(jsPayload, message.getPayload());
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

    /**
     * Init the PG config. If the message has an instantiated config, use that, else create a new one.
     *
     * @param message Message to init from
     */
    private void initPartitionGroupConfig(Message message) {
        partitionGroupConfiguration = Objects.nonNull(message.getPartitionGroupConfiguration())
                ? new PartitionGroupConfigurationJs(message.getPartitionGroupConfiguration())
                : new PartitionGroupConfigurationJs();
    }

    @JsFunction(description = "Get the payload",
            parameters = {},
            returnType = @JsReturnType(type = GenericTLObject.class, description = "Payload"))
    @HostAccess.Export
    public Value getPayload() {
        return interop.toGuestObject(jsPayload);
    }

    @JsFunction(description = "Get the message type for the message",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Message type"))
    @HostAccess.Export
    public String getMessageType() {
        return message.getMessageType();
    }

    @JsFunction(description = "Get the step name for the message",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Step name"))
    @HostAccess.Export
    public String getStepName() {
        return message.getStepName();
    }

    @JsFunction(description = "Get the publishing app name for the message",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Publishing app name"))
    @HostAccess.Export
    public String getPublishingAppName() {
        return message.getContext().getHeaders().getContext().getAppName();
    }

    @JsFunction(description = "Get the time when the message was published",
            parameters = {},
            returnType = @JsReturnType(type = long.class, description = "Publishing Time"))
    @HostAccess.Export
    public long getPublishedTime() {
        return message.getMessagePublishedTime();
    }

    @JsFunction(description = "Get the time when the message started processing",
            parameters = {},
            returnType = @JsReturnType(type = long.class, description = "Processing Start Time"))
    @HostAccess.Export
    public long getMessageProcessingStartedTime() {
        return message.getMessageProcessingStartedTime();
    }

    @JsFunction(description = "Get the total size (in bytes) of the message file and files referenced by the payload.",
            parameters = {},
            returnType = @JsReturnType(type = long.class, description = "Total message size"))
    @HostAccess.Export
    public long getTotalMessageSize() {
        return totalMessageSize;
    }

    /**
     * Get the total size (in bytes) of the message payload and any files it references.
     *
     * @return Total message payload size
     */
    @JsFunction(description = "Get the total size (in bytes) of the message payload and any files it references.",
            parameters = {},
            returnType = @JsReturnType(type = long.class, description = "Total message payload size"))
    @HostAccess.Export
    public long getTotalMessagePayloadSize() {
        return totalMessagePayloadSize;
    }

    @JsFunction(description = "Get the response type for the message; SUCCESS, TIMEOUT, or ERROR",
            parameters = {},
            returnType = @JsReturnType(type = ResponseTypeJs.class, description = "Response type enum"))
    @HostAccess.Export
    public String getResponseType() {
        return responseType.name();
    }

    @JsFunction(description = "Get the error details for the message, if the message is an error",
            parameters = {},
            returnType = @JsReturnType(type = MessageErrorJs.class, description = "Error details"))
    @HostAccess.Export
    public Value getMessageError() {
        return interop.toGuestObject(messageError);
    }

    @JsFunction(description = "Get the PayloadSchemaName for a message",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Payload schema name"))
    @HostAccess.Export
    public String getPayloadSchemaName() {
        return message.getPayloadSchemaName();
    }

    @JsFunction(description = "Get the MessageService for a message",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Message service"))
    @HostAccess.Export
    public String getMessageService() {
        return message.getMessageService();
    }

    @JsFunction(description = "Get the originating region of the message",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Originating region"))
    @HostAccess.Export
    public String getOriginatingTLRegion() {
        return message.getOriginatingTLRegion();
    }

    @JsFunction(description = "Get the destination region of the message",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Destination region"))
    @HostAccess.Export
    public String getDestinationTLRegion() {
        return message.getDestinationTLRegion();
    }

    @JsFunction(description = "Get the if the message is paused",
            parameters = {},
            returnType = @JsReturnType(type = boolean.class, description = "Paused boolean"))
    @HostAccess.Export
    public boolean isPaused() {
        return message.isPaused();
    }

    @JsFunction(description = "Get the partition a message was consumed from",
            parameters = {},
            returnType = @JsReturnType(type = int.class, description = "Consumed from partition"))
    @HostAccess.Export
    public int getConsumedFromPartition() {
        return message.getConsumedFromPartition();
    }

    @JsFunction(description = "Get the partition group a message was published to",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Published to partition group"))
    @HostAccess.Export
    public String getPublishedToPartitionGroup() {
        return message.getPublishedToPartitionGroup();
    }

    @JsFunction(description = "Get the topic a message was consumed from",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Consumed from topic"))
    @HostAccess.Export
    public String getConsumedFromTopic() {
        return convertKafkaTopicToMPFTopicFQN(message.getConsumedFromTopic());
    }

    @JsFunction(description = "Get the partition group configuration",
            parameters = {},
            returnType = @JsReturnType(type = PartitionGroupConfigurationJs.class,
            description = "Partition Group Config"))
    @HostAccess.Export
    public Value getPartitionGroupConfiguration() {
        return interop.toGuestObject(partitionGroupConfiguration);
    }

    /**
     * Determine if the message has a caller
     *
     * @return Whether the message has a caller
     */
    @JsFunction(description = "Determine if the message has a caller",
            parameters = {},
            returnType = @JsReturnType(type = boolean.class, description = "Whether the message has a caller"))
    @HostAccess.Export
    public boolean hasCaller() {
        return message.getMessageClass().isRequest
                ? !message.getStack().isEmpty()
                : message.getStack().size() > 1;
    }

    @JsFunction(description = "Get the name of the application that published this message",
            parameters = {},
            returnType = @JsReturnType(type = String.class,
                    description = "Name of the application that published this message"))
    @HostAccess.Export
    public String getCallingApplicationName() {
        return message.getContext().getHeaders().getContext().getAppName();
    }

    @JsFunction(description = "Get the transaction object id",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Transaction Object id"))
    @HostAccess.Export
    public String getTransactionObjectId() {
        return message.getTransactionObjectId();
    }

    @JsFunction(description = "Get the ID for the request that spawned the message. Only used in Scatter/Gather",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Request's ID"))
    @HostAccess.Export
    public String getRequestId() {
        throw new NotImplementedException("Scatter/Gather not yet implemented");
    }

    @JsFunction(description = "Get the message type for the request that spawned the message."
            + " Only used in Scatter/Gather",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Request's message type"))
    @HostAccess.Export
    public String getRequestMessageType() {
        throw new NotImplementedException("Scatter/Gather not yet implemented");
    }

    @JsFunction(description = "Get the retry configuration for the message",
            parameters = {},
            returnType = @JsReturnType(type = MessageRetrialConfigurationJs.class,
                    description = "Message Retrial Configuration"))
    @HostAccess.Export
    public Value getRetryConfiguration() {
        return interop.toGuestObject(message.getRetrialConfiguration());
    }

    @JsEnum(displayName = "ResponseType",
            values = {
                    @JsEnumValue(name = "SUCCESS", value = "SUCCESS"),
                    @JsEnumValue(name = "TIMEOUT", value = "TIMEOUT"),
                    @JsEnumValue(name = "ERROR", value = "ERROR")
            })
    private static class ResponseTypeJs {
    }
}
