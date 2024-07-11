/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import org.apache.commons.lang3.StringUtils;

import java.util.Objects;

import static com.tracelink.dnp.api.context.messages.MPFMessageClass.ACTIVITY_RESPONSE;
import static com.tracelink.dnp.api.context.messages.MPFMessageClass.DECIDER_RESPONSE;
import static com.tracelink.dnp.api.context.messages.MPFMessageClass.ERROR_RESPONSE;
import static com.tracelink.dnp.api.context.messages.MPFMessageClass.TRANSACTION_RESPONSE;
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
    private MessageAdapter messageAdapter;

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
     * Gets message adapter.
     *
     * @return the message adapter
     */
    public MessageAdapter getMessageAdapter() {
        return messageAdapter;
    }

    /**
     * Sets message adapter.
     *
     * @param messageAdapter the message adapter
     */
    public void setMessageAdapter(MessageAdapter messageAdapter) {
        this.messageAdapter = messageAdapter;
    }

    /**
     * Set the message adapter and return this message object
     *
     * @param messageAdapter the message adapter
     * @return this message object
     */
    public MPFIntermediateMessageV2 withMessageAdapter(MessageAdapter messageAdapter) {
        this.messageAdapter = messageAdapter;
        return this;
    }
}
