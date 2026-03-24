package com.tracelink.dnp.sdk.tracing.operation.impl;

import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;

/**
 * OperationInformation implementation corresponding to the Process Message operation
 * (Opus SDK processing of an async message off Kafka via MPF).
 */
public class ProcessMessageOperationInformation extends OperationInformation {

    private String messageService;
    private String messageType;

    /**
     * Create a new ProcessMessageOperationInformation.
     */
    public ProcessMessageOperationInformation() {
        super();
    }

    /**
     * Add a message service.
     *
     * @param messageService - message service
     * @return operation information
     */
    public ProcessMessageOperationInformation withMessageService(String messageService) {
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
    public ProcessMessageOperationInformation withMessageType(String messageType) {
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
     * Add a span operation type.
     *
     * @param spanOperationType - span operation type
     * @return operation information
     */
    public ProcessMessageOperationInformation withSpanOperationType(SpanOperationType spanOperationType) {
        this.spanOperationType = spanOperationType;
        return this;
    }

    /**
     * Add an operation identifier.
     *
     * @param operationIdentifier - operation identifier
     * @return operation information
     */
    public ProcessMessageOperationInformation withOperationIdentifier(String operationIdentifier) {
        this.operationIdentifier = operationIdentifier;
        return this;
    }

    /**
     * Add a processing identifier.
     *
     * @param processingIdentifier - processing identifier
     * @return operation information
     */
    public ProcessMessageOperationInformation withProcessingIdentifier(String processingIdentifier) {
        this.processingIdentifier = processingIdentifier;
        return this;
    }

    /**
     * Add a module name.
     *
     * @param moduleName - module name
     * @return operation information
     */
    public ProcessMessageOperationInformation withModuleName(String moduleName) {
        this.moduleName = moduleName;
        return this;
    }

    /**
     * Add an application name.
     *
     * @param applicationName - application name
     * @return operation information
     */
    public ProcessMessageOperationInformation withApplicationName(String applicationName) {
        this.applicationName = applicationName;
        return this;
    }

    /**
     * Add an application ID.
     *
     * @param applicationId - application ID
     * @return operation information
     */
    public ProcessMessageOperationInformation withApplicationId(String applicationId) {
        this.applicationId = applicationId;
        return this;
    }

    /**
     * Add a deployment ID.
     *
     * @param deploymentId - deployment ID
     * @return operation information
     */
    public ProcessMessageOperationInformation withDeploymentId(String deploymentId) {
        this.deploymentId = deploymentId;
        return this;
    }

    /**
     * Add a manifest ID.
     *
     * @param manifestId - manifest ID
     * @return operation information
     */
    public ProcessMessageOperationInformation withManifestId(String manifestId) {
        this.manifestId = manifestId;
        return this;
    }

    /**
     * Add an owner ID.
     *
     * @param ownerId - owner ID
     * @return operation information
     */
    public ProcessMessageOperationInformation withOwnerId(String ownerId) {
        this.ownerId = ownerId;
        return this;
    }

    /**
     * Add a contextual owner ID.
     *
     * @param contextualOwnerId - contextual owner ID
     * @return operation information
     */
    public ProcessMessageOperationInformation withContextualOwnerId(String contextualOwnerId) {
        this.contextualOwnerId = contextualOwnerId;
        return this;
    }

    /**
     * Add a license plate.
     *
     * @param licensePlate - license plate
     * @return operation information
     */
    public ProcessMessageOperationInformation withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    /**
     * Add internal request headers in Opus flavor.
     *
     * @param internalRequestHeaders - internal request headers
     * @return operation information
     */
    public ProcessMessageOperationInformation withInternalRequestHeaders(
            HeadersInternalRequestHeaderV2 internalRequestHeaders) {
        this.internalRequestHeaders = internalRequestHeaders;
        return this;
    }
}