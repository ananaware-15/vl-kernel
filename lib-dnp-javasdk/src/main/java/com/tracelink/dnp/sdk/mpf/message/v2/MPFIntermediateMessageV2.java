/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2;

import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.sdk.mpf.message.MPFMessageStateHolder;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.Objects;

import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.CONSUMER_BATCH_ID_KEY;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.CONSUMER_CLIENT_ID_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getLatestMessageStackEntry;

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
        this.messageStateHolder = new MPFMessageStateHolder(determineMessageProcessingIdToUpdate());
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
        this.messageStateHolder = new MPFMessageStateHolder(determineMessageProcessingIdToUpdate());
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
     * Sets message adapter.
     *
     * @param messageStateHolder the message state holder from the adapter
     */
    public void setMessageAdapter(MPFMessageStateHolder messageStateHolder) {
        this.messageStateHolder = messageStateHolder;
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
     * @param childProcessingId child processing id
     */
    public void setMessageStateToAwaitResponse(String childProcessingId) {
        this.messageStateHolder.setMessageState(childProcessingId);
    }

    /**
     * Update the messageStateHolder to have error state
     */
    public void setErrorMessageState() {
        this.messageStateHolder.setErrorMessageState();
    }

    /**
     * determine the processing id of the calling message
     *
     * @return processing id of the caller
     */
    public String determineCallerProcessingId() {
        MessageStackEntry latestStackEntry = getLatestMessageStackEntry(this.getMessage());
        if (Objects.isNull(latestStackEntry)) {
            return "unknown";
        }
        return latestStackEntry.getMessageProcessingId();
    }

    /**
     * Determine where to use the incoming message or the caller processing id to set message state
     *
     * @return message processing id of the message to update its state
     */
    private String determineMessageProcessingIdToUpdate() {
        return (RequestMessageUtils.isResponseOrErrorMessageClass(this.getMessage().getMessageClass())
                ? this.determineCallerProcessingId()
                : this.getMessage().getMessageProcessingId());
    }
}
