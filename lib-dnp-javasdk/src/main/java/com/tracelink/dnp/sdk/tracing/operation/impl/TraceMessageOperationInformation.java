package com.tracelink.dnp.sdk.tracing.operation.impl;

import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;

/**
 * OperationInformation implementation corresponding to the Process Message and Send Message operation
 * (Opus SDK processing of an async message off Kafka via MPF).
 */
public class TraceMessageOperationInformation extends OperationInformation {

    private String messageService;
    private String messageType;
    private String msgProcessingIdentifier;

    /**
     * Create a new ProcessMessageOperationInformation.
     */
    public TraceMessageOperationInformation() {
        super();
    }

    /**
     * Add a message service.
     *
     * @param messageService - message service
     * @return operation information
     */
    public TraceMessageOperationInformation withMessageService(String messageService) {
        this.messageService = messageService;
        return this;
    }

    /**
     * Get the message service.
     *
     * @return message service
     */
    public String getMessageService() {
        return messageService;
    }

    /**
     * Add a message type.
     *
     * @param messageType - message type
     * @return operation information
     */
    public TraceMessageOperationInformation withMessageType(String messageType) {
        this.messageType = messageType;
        return this;
    }

    /**
     * Get the message type.
     *
     * @return message type
     */
    public String getMessageType() {
        return messageType;
    }

    /**
     * Add a message processing identifier.
     *
     * @param msgProcessingIdentifier - message processing identifier
     * @return operation information
     */
    public TraceMessageOperationInformation withMsgProcessingIdentifier(String msgProcessingIdentifier) {
        this.msgProcessingIdentifier = msgProcessingIdentifier;
        return this;
    }

    /**
     * Get the message processing identifier.
     *
     * @return message processing identifier.
     */
    public String getMsgProcessingIdentifier() {
        return msgProcessingIdentifier;
    }

    /**
     * Add a span operation type.
     *
     * @param spanOperationType - span operation type
     * @return operation information
     */
    public TraceMessageOperationInformation withSpanOperationType(SpanOperationType spanOperationType) {
        this.spanOperationType = spanOperationType;
        return this;
    }

    /**
     * Add an operation identifier.
     *
     * @param operationIdentifier - operation identifier
     * @return operation information
     */
    public TraceMessageOperationInformation withOperationIdentifier(String operationIdentifier) {
        this.operationIdentifier = operationIdentifier;
        return this;
    }

    /**
     * Add a module name.
     *
     * @param moduleName - module name
     * @return operation information
     */
    public TraceMessageOperationInformation withModuleName(String moduleName) {
        this.moduleName = moduleName;
        return this;
    }

    /**
     * Add an application name.
     *
     * @param applicationName - application name
     * @return operation information
     */
    public TraceMessageOperationInformation withApplicationName(String applicationName) {
        this.applicationName = applicationName;
        return this;
    }

    /**
     * Add an application ID.
     *
     * @param applicationId - application ID
     * @return operation information
     */
    public TraceMessageOperationInformation withApplicationId(String applicationId) {
        this.applicationId = applicationId;
        return this;
    }

    /**
     * Add a deployment ID.
     *
     * @param deploymentId - deployment ID
     * @return operation information
     */
    public TraceMessageOperationInformation withDeploymentId(String deploymentId) {
        this.deploymentId = deploymentId;
        return this;
    }

    /**
     * Add a manifest ID.
     *
     * @param manifestId - manifest ID
     * @return operation information
     */
    public TraceMessageOperationInformation withManifestId(String manifestId) {
        this.manifestId = manifestId;
        return this;
    }

    /**
     * Add an owner ID.
     *
     * @param ownerId - owner ID
     * @return operation information
     */
    public TraceMessageOperationInformation withOwnerId(String ownerId) {
        this.ownerId = ownerId;
        return this;
    }

    /**
     * Add a contextual owner ID.
     *
     * @param contextualOwnerId - contextual owner ID
     * @return operation information
     */
    public TraceMessageOperationInformation withContextualOwnerId(String contextualOwnerId) {
        this.contextualOwnerId = contextualOwnerId;
        return this;
    }

    /**
     * Add a license plate.
     *
     * @param licensePlate - license plate
     * @return operation information
     */
    public TraceMessageOperationInformation withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    /**
     * Add internal request headers in Opus flavor.
     *
     * @param internalRequestHeaders - internal request headers
     * @return operation information
     */
    public TraceMessageOperationInformation withInternalRequestHeaders(
            HeadersInternalRequestHeaderV2 internalRequestHeaders) {
        this.internalRequestHeaders = internalRequestHeaders;
        return this;
    }
}