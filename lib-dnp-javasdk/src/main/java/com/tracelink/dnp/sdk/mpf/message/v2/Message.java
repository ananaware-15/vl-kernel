/*
 *  Copyright (C) 2023. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2;

import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.messages.TLMessageFlowState;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.MessageS3Detail;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.utils.parser.Json;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Optional;

/**
 * Message for storage in S3/kafka.
 * Created by alyman on 18Nov2021
 */
public class Message extends BaseMessageDetail<Message> implements MPFPayloadBase {
    private String s3MessageFile;
    private String s3MessageKey;
    private String s3VersionId;
    private MessageRetrialConfiguration retrialConfiguration;
    private PartitionGroupConfiguration partitionGroupConfiguration;
    private MessageError messageError;
    private int currentRetryCount;
    private long messageDelay;
    private MessageS3Detail s3Details;
    private TLMessageFlowState messageFlow;
    private MessageContext context;
    private List<MessageStackEntry> stack;
    private String schemaVersion;

    /**
     * Gets s3 message file.
     *
     * @return the s3 message file
     */
    public String getS3MessageFile() {
        return s3MessageFile;
    }

    /**
     * Sets s3 message file.
     *
     * @param s3MessageFile the s3 message file
     */
    public void setS3MessageFile(String s3MessageFile) {
        this.s3MessageFile = s3MessageFile;
    }

    /**
     * With s3 message file message.
     *
     * @param s3MessageFile the s3 message file
     * @return the message
     */
    public Message withS3MessageFile(String s3MessageFile) {
        this.s3MessageFile = s3MessageFile;
        return this;
    }

    /**
     * Gets s3 message key.
     *
     * @return the s3 message key
     */
    public String getS3MessageKey() {
        return s3MessageKey;
    }

    /**
     * Gets s3 message key. If s3 message key is blank, one will be created based on the state of this Message.
     *
     * @return the s3 message key
     */
    public String determineS3MessageKey() {
        return StringUtils.isBlank(s3MessageKey) ? createS3MessageKeyForSelf() : s3MessageKey;
    }

    /**
     * Sets s3 message key.
     *
     * @param s3MessageKey the s3 message key
     */
    public void setS3MessageKey(String s3MessageKey) {
        this.s3MessageKey = s3MessageKey;
    }

    /**
     * With s3 message key.
     *
     * @param s3MessageKey the s3 message key
     * @return the message
     */
    public Message withS3MessageKey(String s3MessageKey) {
        this.s3MessageKey = s3MessageKey;
        return this;
    }

    /**
     * Gets s3 version id.
     *
     * @return the s3 version id
     */
    public String getS3VersionId() {
        return s3VersionId;
    }

    /**
     * Sets s3 version id.
     *
     * @param s3VersionId the s3 version id
     */
    public void setS3VersionId(String s3VersionId) {
        this.s3VersionId = s3VersionId;
    }

    /**
     * With s3 version id message.
     *
     * @param s3VersionId the s3 version id
     * @return the message
     */
    public Message withS3VersionId(String s3VersionId) {
        this.s3VersionId = s3VersionId;
        return this;
    }

    /**
     * Get the PartitionGroupConfiguration object.
     *
     * @return Partition Group Configuration
     */
    public PartitionGroupConfiguration getPartitionGroupConfiguration() {
        return partitionGroupConfiguration;
    }

    /**
     * Set the value for partition group configuration.
     *
     * @param partitionGroupConfiguration Partition Group Configuration object
     */
    public void setPartitionGroupConfiguration(PartitionGroupConfiguration partitionGroupConfiguration) {
        this.partitionGroupConfiguration = partitionGroupConfiguration;
    }

    /**
     * Set the value for partition group configuration and returns the message.
     *
     * @param partitionGroupConfiguration Partition Group Configuration object
     * @return the message
     */
    public Message withPartitionGroupConfiguration(PartitionGroupConfiguration partitionGroupConfiguration) {
        this.partitionGroupConfiguration = partitionGroupConfiguration;
        return this;
    }

    /**
     * Gets message retrial configuration for backoff retry algorithm
     *
     * @return the message retrial configuration for backoff retry algorithm
     */
    public MessageRetrialConfiguration getRetrialConfiguration() {
        return retrialConfiguration;
    }

    /**
     * Sets message retrial configuration for backoff retry algorithm.
     *
     * @param retrialConfiguration the message retrial configuration for backoff retry algorithm
     */
    public void setRetrialConfiguration(MessageRetrialConfiguration retrialConfiguration) {
        this.retrialConfiguration = retrialConfiguration;
    }

    /**
     * With message retrial configuration for backoff retry algorithm.
     *
     * @param retrialConfiguration the message retrial configuration for backoff retry algorithm
     * @return the message
     */
    public Message withRetrialConfiguration(MessageRetrialConfiguration retrialConfiguration) {
        this.retrialConfiguration = retrialConfiguration;
        return this;
    }

    /**
     * Gets current retry count used for backoff retry algorithm
     *
     * @return the current retry count used for backoff retry algorithm
     */
    public int getCurrentRetryCount() {
        return currentRetryCount;
    }

    /**
     * Sets current retry count used for backoff retry algorithm.
     *
     * @param currentRetryCount the current retry count used for backoff retry algorithm
     */
    public void setCurrentRetryCount(int currentRetryCount) {
        this.currentRetryCount = currentRetryCount;
    }

    /**
     * With current retry count used for backoff retry algorithm.
     *
     * @param currentRetryCount the current retry count used for backoff retry algorithm
     * @return the message
     */
    public Message withCurrentRetryCount(int currentRetryCount) {
        this.currentRetryCount = currentRetryCount;
        return this;
    }

    /**
     * Get the MessageError.
     *
     * @return Message error
     */
    public MessageError getMessageError() {
        return messageError;
    }

    /**
     * Set the MessageError.
     *
     * @param messageError MessageError object
     */
    public void setMessageError(MessageError messageError) {
        this.messageError = messageError;
    }

    /**
     * Set the MessageError and return this Message object.
     *
     * @param messageError Value to set
     * @return Message object
     */
    public Message withMessageError(MessageError messageError) {
        this.messageError = messageError;
        return this;
    }

    /**
     * Gets s3 details.
     *
     * @return the s3 details
     */
    public MessageS3Detail getS3Details() {
        return s3Details;
    }

    /**
     * Sets s3 details.
     *
     * @param s3Details the s3 details
     */
    public void setS3Details(MessageS3Detail s3Details) {
        this.s3Details = s3Details;
    }

    /**
     * With s3 details message.
     *
     * @param s3Details the s3 details
     * @return the message
     */
    public Message withS3Details(MessageS3Detail s3Details) {
        this.s3Details = s3Details;
        return this;
    }

    /**
     * Gets message flow.
     *
     * @return the message flow
     */
    public TLMessageFlowState getMessageFlow() {
        return messageFlow;
    }

    /**
     * Sets message flow.
     *
     * @param messageFlow the message flow
     */
    public void setMessageFlow(TLMessageFlowState messageFlow) {
        this.messageFlow = messageFlow;
    }

    /**
     * With message flow message.
     *
     * @param messageFlow the message flow
     * @return the message
     */
    public Message withMessageFlow(TLMessageFlowState messageFlow) {
        this.messageFlow = messageFlow;
        return this;
    }

    /**
     * Gets context.
     *
     * @return the context
     */
    public MessageContext getContext() {
        return context;
    }

    /**
     * Sets context.
     *
     * @param context the context
     */
    public void setContext(MessageContext context) {
        this.context = context;
    }

    /**
     * With context message.
     *
     * @param context the context
     * @return the message
     */
    public Message withContext(MessageContext context) {
        this.context = context;
        return this;
    }

    /**
     * Gets stack.
     *
     * @return the stack
     */
    public List<MessageStackEntry> getStack() {
        return stack;
    }

    /**
     * Sets stack.
     *
     * @param stack the stack
     */
    public void setStack(List<MessageStackEntry> stack) {
        this.stack = stack;
    }

    /**
     * With stack message.
     *
     * @param stack the stack
     * @return the message
     */
    public Message withStack(List<MessageStackEntry> stack) {
        this.stack = stack;
        return this;
    }

    /**
     * Gets schema version.
     *
     * @return the schema version
     */
    public String getSchemaVersion() {
        return schemaVersion;
    }

    /**
     * Sets schema version.
     *
     * @param schemaVersion the schema version
     */
    public void setSchemaVersion(String schemaVersion) {
        this.schemaVersion = schemaVersion;
    }

    /**
     * With schema version message.
     *
     * @param schemaVersion the schema version
     * @return the message
     */
    public Message withSchemaVersion(String schemaVersion) {
        this.schemaVersion = schemaVersion;
        return this;
    }

    @Override
    public MPFPayloadBase withOwnerId(String ownerId) {
        context.getHeaders().getContext().setOwnerId(ownerId);
        return this;
    }

    public long getMessageDelay() {
        return messageDelay;
    }

    public void setMessageDelay(long messageDelay) {
        this.messageDelay = messageDelay;
    }

    public Message withMessageDelay(long messageDelay) {
        this.messageDelay = messageDelay;
        return this;
    }

    /**
     * The clone method to create a new instance of MessageInternal that has the same content
     *
     * @return - a new instance that has the same content for this MessageInternal instance
     */
    public Message clone() {
        return Json.encode(this)
                .flatMap(jsonStr -> Json.decodeValue(jsonStr, Message.class))
                .orElseThrow(err -> new IllegalStateException("Failed to clone Message", err));
    }

    /**
     * Populates the child entry list with this message as the first entry.
     *
     * @return This Message, with child message list populated.
     */
    public Message populateSelfToS3ChildList() {
        s3Details.withChildListEntry(MessageChildListEntry.convertToChildListEntry(this));
        return this;
    }

    /**
     * Gets the request message details from this message if it is a response or creates them if it is a request.
     *
     * @return The request message details for this message.
     */
    public MessageRequestDetail createMessageRequestDetailForSelf() {
        return messageClass.isRequest ? new MessageRequestDetail().withRequestMessageType(messageType)
                .withRequestMessageService(messageService)
                .withRequestPayloadSchemaName(payloadSchemaName)
                .withRequestPayload(payload)
                .withRequestMessageClass(messageClass)
                .withRequestPartitionGroupName(Optional.ofNullable(partitionGroupConfiguration)
                        .map(PartitionGroupConfiguration::getPartitionGroupName)
                        .orElse(null))
                .withRequestMessageContext(context)
                : s3Details.getRequestDetails();
    }

    /**
     * Creates and returns the s3 message key where this message will be stored.
     *
     * @return The s3 key where this message will be stored based on current message values.
     */
    private String createS3MessageKeyForSelf() {
        return MPFS3Helper.generateS3KeyForV2Message(messageProcessingId,
                context.getPublishingOwnerId(), messageProcessingStartedTime,
                context.getHeaders().getDataspace());
    }

    /**
     * Creates and returns the s3 message key where this message will be stored.
     *
     * @return The s3 key where this message will be stored based on current message values.
     */
    public String createS3TransferMessageKeyForSelf() {
        return MPFS3Helper.generateS3KeyForV2Message(messageProcessingId,
                context.getPublishingOwnerId(), messageProcessingStartedTime,
                context.getHeaders().getDataspace(), S3TypeEnum.TRANSFER);
    }

    /**
     * Creates and returns a legacy s3 message key where this message will be stored.
     *
     * @return The legacy s3 key where this message will be stored based on current message values.
     */
    public String createLegacyS3MessageKeyForSelf() {
        return MPFS3Helper.generateLegacyS3KeyForV2Message(messageProcessingId, context.getPublishingOwnerId(),
                messageProcessingStartedTime, context.getHeaders().getDataspace());
    }

    /**
     * Creates and returns the legacy s3 message key where this message will be stored in the transfer bucket.
     *
     * @return The s3 key where this message will be stored based on current message values.
     */
    public String createLegacyS3TransferMessageKeyForSelf() {
        return MPFS3Helper.generateLegacyS3KeyForV2Message(messageProcessingId,
                context.getPublishingOwnerId(), messageProcessingStartedTime,
                context.getHeaders().getDataspace(), S3TypeEnum.TRANSFER);
    }

    /**
     * Populates the s3 message key in the legacy format where this message will be stored and returns this
     * message object.
     *
     * @return This message, with s3MessageKey populated.
     */
    public Message populateLegacyS3MessageKeyForSelf() {
        s3MessageKey = createLegacyS3MessageKeyForSelf();
        return this;
    }

    /**
     * Populates the s3 message key where this message will be stored and returns this message object.
     *
     * @return This message, with s3MessageKey populated.
     */
    public Message populateS3MessageKeyForSelf() {
        s3MessageKey = createS3MessageKeyForSelf();
        return this;
    }
}
