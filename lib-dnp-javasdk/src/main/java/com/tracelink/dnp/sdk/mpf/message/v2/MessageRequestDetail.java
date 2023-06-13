/*
 *  Copyright (C) 2023. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2;

import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;

/**
 * Request message details to preserve when sending a response.
 * Created by jpowell on 22AUG2022
 */
public class MessageRequestDetail {
    private String requestMessageType;
    private String requestMessageService;
    private String requestPayloadSchemaName;
    private String requestPayload;
    private MPFMessageClass requestMessageClass;
    private PartitionGroupConfiguration requestPartitionGroupConfiguration;
    private MessageContext requestMessageContext;

    /**
     * Gets request message type.
     *
     * @return the request message type
     */
    public String getRequestMessageType() {
        return requestMessageType;
    }

    /**
     * Sets request message type.
     *
     * @param requestMessageType the request message type
     */
    public void setRequestMessageType(String requestMessageType) {
        this.requestMessageType = requestMessageType;
    }

    /**
     * With request message type.
     *
     * @param requestMessageType the request message type
     * @return this message request detail for chaining
     */
    public MessageRequestDetail withRequestMessageType(String requestMessageType) {
        this.requestMessageType = requestMessageType;
        return this;
    }

    /**
     * Gets request message service.
     *
     * @return the request message service
     */
    public String getRequestMessageService() {
        return requestMessageService;
    }

    /**
     * Sets request message service.
     *
     * @param requestMessageService the request message service
     */
    public void setRequestMessageService(String requestMessageService) {
        this.requestMessageService = requestMessageService;
    }

    /**
     * With request message service.
     *
     * @param requestMessageService the request message service
     * @return this message request detail for chaining
     */
    public MessageRequestDetail withRequestMessageService(String requestMessageService) {
        this.requestMessageService = requestMessageService;
        return this;
    }

    /**
     * Gets request payload schema name.
     *
     * @return the request payload schema name
     */
    public String getRequestPayloadSchemaName() {
        return requestPayloadSchemaName;
    }

    /**
     * Sets request payload schema name.
     *
     * @param requestPayloadSchemaName the request payload schema name
     */
    public void setRequestPayloadSchemaName(String requestPayloadSchemaName) {
        this.requestPayloadSchemaName = requestPayloadSchemaName;
    }

    /**
     * With request payload schema name.
     *
     * @param requestPayloadSchemaName the request payload schema name
     * @return this message request detail for chaining
     */
    public MessageRequestDetail withRequestPayloadSchemaName(String requestPayloadSchemaName) {
        this.requestPayloadSchemaName = requestPayloadSchemaName;
        return this;
    }

    /**
     * Gets request payload.
     *
     * @return the request payload
     */
    public String getRequestPayload() {
        return requestPayload;
    }

    /**
     * Sets request payload.
     *
     * @param requestPayload the request payload
     */
    public void setRequestPayload(String requestPayload) {
        this.requestPayload = requestPayload;
    }

    /**
     * With request payload.
     *
     * @param requestPayload the request payload
     * @return this message request detail for chaining
     */
    public MessageRequestDetail withRequestPayload(String requestPayload) {
        this.requestPayload = requestPayload;
        return this;
    }

    /**
     * Gets request message class.
     *
     * @return the request message class
     */
    public MPFMessageClass getRequestMessageClass() {
        return requestMessageClass;
    }

    /**
     * Sets request message class.
     *
     * @param requestMessageClass the request message class
     */
    public void setRequestMessageClass(MPFMessageClass requestMessageClass) {
        this.requestMessageClass = requestMessageClass;
    }

    /**
     * With request message class.
     *
     * @param requestMessageClass the request message class
     * @return this message request detail for chaining
     */
    public MessageRequestDetail withRequestMessageClass(MPFMessageClass requestMessageClass) {
        this.requestMessageClass = requestMessageClass;
        return this;
    }

    /**
     * Gets request partition group configuration.
     *
     * @return the request partition group configuration
     */
    public PartitionGroupConfiguration getRequestPartitionGroupConfiguration() {
        return requestPartitionGroupConfiguration;
    }

    /**
     * Sets request partition group configuration.
     *
     * @param requestPartitionGroupConfiguration the request partition group configuration
     */
    public void setRequestPartitionGroupConfiguration(PartitionGroupConfiguration requestPartitionGroupConfiguration) {
        this.requestPartitionGroupConfiguration = requestPartitionGroupConfiguration;
    }

    /**
     * With request partition group configuration.
     *
     * @param requestPartitionGroupConfiguration the request partition group configuration
     * @return this message request detail for chaining
     */
    public MessageRequestDetail withRequestPartitionGroupConfiguration(
            PartitionGroupConfiguration requestPartitionGroupConfiguration) {
        this.requestPartitionGroupConfiguration = requestPartitionGroupConfiguration;
        return this;
    }

    /**
     * Gets request message context.
     *
     * @return the request message context
     */
    public MessageContext getRequestMessageContext() {
        return requestMessageContext;
    }

    /**
     * Sets request message context.
     *
     * @param requestMessageContext the request message context
     */
    public void setRequestMessageContext(MessageContext requestMessageContext) {
        this.requestMessageContext = requestMessageContext;
    }

    /**
     * With request message context.
     *
     * @param requestMessageContext the request message context
     * @return this message request detail for chaining
     */
    public MessageRequestDetail withRequestMessageContext(MessageContext requestMessageContext) {
        this.requestMessageContext = requestMessageContext;
        return this;
    }
}
