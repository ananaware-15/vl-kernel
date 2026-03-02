/*
 *  Copyright (C) 2025. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2;

import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.MPFMessageStateHolder;
import org.apache.commons.lang3.StringUtils;

import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.CONSUMER_BATCH_ID_KEY;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.CONSUMER_CLIENT_ID_KEY;

/**
 * The intermediate class that contains required information and clients that can be used to execute message handlers
 * Created by itopping at 1/10/2022
 */
public class MPFIntermediateMessageV2 implements MPFIntermediateMessageBase {
    private Message message;
    private TLObject decodedPayload;
    private HeadersInternalRequestHeaderV2 updatedHeader;

    private TLContext context;
    private MPFContextReqsCarrier contextReqs;
    private ContextLogger contextLogger;
    private String consumerClientId;
    private String consumerBatchId;
    private MPFMessageStateHolder messageStateHolder;
    // Only applicable for response messages
    private PartitionGroupConfiguration parentPartitionGroupConfiguration;
    private Long originalMessageFileSize;
    private String originalContextualOwner;
    private String originalAuthzToken;

    /**
     * Getter for message.
     *
     * @return Value of message
     */
    public Message getMessage() {
        return message;
    }

    /**
     * Setter for message.
     *
     * @param message New value of message
     */
    public void setMessage(Message message) {
        this.message = message;
    }

    /**
     * Getter for decodedPayload.
     *
     * @return Value of decodedPayload
     */
    public TLObject getDecodedPayload() {
        return decodedPayload;
    }

    /**
     * Setter for decodedPayload.
     *
     * @param decodedPayload New value of decodedPayload
     */
    public void setDecodedPayload(TLObject decodedPayload) {
        this.decodedPayload = decodedPayload;
    }

    public MPFIntermediateMessageV2 withDecodedPayload(TLObject decodedPayload) {
        this.decodedPayload = decodedPayload;
        return this;
    }

    /**
     * Getter for updatedHeader.
     *
     * @return Value of updatedHeader
     */
    public HeadersInternalRequestHeaderV2 getUpdatedHeader() {
        return updatedHeader;
    }

    /**
     * Setter for updatedHeader.
     *
     * @param updatedHeader New value of updatedHeader
     */
    public void setUpdatedHeader(
            HeadersInternalRequestHeaderV2 updatedHeader) {
        this.updatedHeader = updatedHeader;
    }

    public MPFIntermediateMessageV2 withUpdatedHeader(HeadersInternalRequestHeaderV2 updatedHeader) {
        this.updatedHeader = updatedHeader;
        return this;
    }

    /**
     * Getter for context.
     *
     * @return Value of context
     */
    public TLContext getContext() {
        return context;
    }

    /**
     * Setter for context.
     *
     * @param context New value of context
     */
    public void setContext(TLContext context) {
        this.context = context;
    }

    /**
     * Getter for contextReqs.
     *
     * @return Value of contextReqs
     */
    public MPFContextReqsCarrier getContextReqs() {
        return contextReqs;
    }

    /**
     * Setter for contextReqs.
     *
     * @param contextReqs New value of contextReqs
     */
    public void setContextReqs(MPFContextReqsCarrier contextReqs) {
        this.contextReqs = contextReqs;
    }

    /**
     * Getter for contextLogger.
     *
     * @return Value of contextLogger
     */
    public ContextLogger getContextLogger() {
        return contextLogger;
    }

    /**
     * Setter for contextLogger.
     *
     * @param contextLogger New value of contextLogger
     */
    public void setContextLogger(ContextLogger contextLogger) {
        this.contextLogger = contextLogger;
    }

    /**
     * Constructor with contextLogger
     * @param contextLogger contextLogger to use
     * @return  constructed MPFIntermediateMessageV2
     */
    public MPFIntermediateMessageV2 withContextLogger(ContextLogger contextLogger) {
        this.contextLogger = contextLogger;
        if (StringUtils.isNotEmpty(this.consumerClientId)) {
            this.contextLogger.addBusinessContext(CONSUMER_CLIENT_ID_KEY, consumerClientId);
        }
        if (StringUtils.isNotEmpty(this.consumerBatchId)) {
            this.contextLogger.addBusinessContext(CONSUMER_BATCH_ID_KEY, consumerBatchId);
        }

        return this;
    }

    /**
     * The constructor for MPFIntermediateMessage
     *
     * @param message     - message
     */
    public MPFIntermediateMessageV2(Message message) {
        this.message = message;
        this.messageStateHolder = new MPFMessageStateHolder();
    }

    /**
     * The constructor for MPFIntermediateMessage
     *
     * @param message     - message
     * @param contextReqs - contextReqs
     */
    public MPFIntermediateMessageV2(Message message, MPFContextReqsCarrier contextReqs) {
        this.message = message;
        this.contextReqs = contextReqs;
        this.messageStateHolder = new MPFMessageStateHolder();
    }

    public MPFPayloadBase withOwnerId(String ownerId) {
        return message.withOwnerId(ownerId);
    }

    /**
     * Setter for consumerClientId
     * @param consumerClientId value to set
     * @return updated MPFIntermediateMessageV2
     */
    public MPFIntermediateMessageV2 withConsumerClientId(String consumerClientId) {
        this.consumerClientId = consumerClientId;
        return this;
    }

    /**
     * Setter for consumerBatchId
     * @param consumerBatchId value to set
     * @return updated MPFIntermediateMessageV2
     */
    public MPFIntermediateMessageV2 withConsumerBatchId(String consumerBatchId) {
        this.consumerBatchId = consumerBatchId;
        return this;
    }

    /**
     * Gets the message state holder.
     *
     * @return the message state holder
     */
    public MPFMessageStateHolder getMessageStateHolder() {
        return messageStateHolder;
    }

    /**
     * Set the message state holder and return this message object
     *
     * @param messageStateHolder the message state holder from the adapter
     * @return this message object
     */
    public MPFIntermediateMessageV2 withMessageStateHolder(MPFMessageStateHolder messageStateHolder) {
        this.messageStateHolder = messageStateHolder;
        return this;
    }

    /**
     * Set message state on the state holder
     *
     * @param state message state to set to
     */
    public void setMessageState(MPFMessageState state) {
        this.messageStateHolder.setMessageState(state);
    }

    /**
     * Set message state to AWAITING_RESPONSE with child processing id
     *
     * @param childProcessingId          message processing id of child message
     * @param childProcessingStartedTime message processing started time of child message
     */
    public void setMessageStateToAwaitResponse(String childProcessingId, long childProcessingStartedTime) {
        this.messageStateHolder.setMessageState(childProcessingId, childProcessingStartedTime);
    }

    /**
     * Set message state to AWAITING_RESPONSE with target message service
     *
     * @param targetMessageService       target message service to set for AWAITING_RESPONSE state
     */
    public void setMessageStateToAwaitResponse(String targetMessageService) {
        this.messageStateHolder.setMessageState(targetMessageService);
    }

    /**
     * Update the messageStateHolder to have error state
     */
    public void setErrorMessageState() {
        this.messageStateHolder.setErrorMessageState();
    }

    /**
     * Get the parent partition group configuration for this message. Empty optional if not applicable.
     *
     * @return Optional of parent partition group configuration. Empty optional if not applicable.
     */
    public Optional<PartitionGroupConfiguration> getParentPartitionGroupConfiguration() {
        return Optional.ofNullable(parentPartitionGroupConfiguration);
    }

    /**
     * Set parent partition group configuration for the message
     *
     * @param parentPartitionGroupConfiguration Parent partition group configuration for the message
     */
    public void setParentPartitionGroupConfiguration(PartitionGroupConfiguration parentPartitionGroupConfiguration) {
        this.parentPartitionGroupConfiguration = parentPartitionGroupConfiguration;
    }

    /**
     * Get the original message file size.
     *
     * @return The original message file size
     */
    public Optional<Long> getOriginalMessageFileSize() {
        return Optional.ofNullable(originalMessageFileSize);
    }

    /**
     * Set the original message file size
     *
     * @param originalMessageFileSize The original message file size to set
     */
    public void setOriginalMessageFileSize(long originalMessageFileSize) {
        this.originalMessageFileSize = originalMessageFileSize;
    }

    /**
     * Get the original contextual owner id.
     *
     * @return The original contextual owner id
     */
    public Optional<String> getOriginalContextualOwner() {
        return Optional.ofNullable(originalContextualOwner);
    }

    /**
     * Set the original contextual owner id.
     *
     * @param originalContextualOwner The original contextual owner id
     */
    public void setOriginalContextualOwner(String originalContextualOwner) {
        this.originalContextualOwner = originalContextualOwner;
    }

    /**
     * Get the original Authz token.
     *
     * @return The original Authz token
     */
    public Optional<String> getOriginalAuthzToken() {
        return Optional.ofNullable(originalAuthzToken);
    }

    /**
     * Set the original Authz token
     *
     * @param originalAuthzToken The original Authz token
     */
    public void setOriginalAuthzToken(String originalAuthzToken) {
        this.originalAuthzToken = originalAuthzToken;
    }
}
