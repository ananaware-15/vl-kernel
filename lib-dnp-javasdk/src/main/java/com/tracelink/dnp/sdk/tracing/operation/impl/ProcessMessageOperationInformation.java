package com.tracelink.dnp.sdk.tracing.operation.impl;

import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;

import java.util.Map;

/**
 * OperationInformation implementation corresponding to the Process Message operation
 * (Opus SDK processing of an async message off Kafka via MPF).
 */
public class ProcessMessageOperationInformation extends OperationInformation {

    private String messageService;
    private String messageType;

    public ProcessMessageOperationInformation() {
        super();
    }

    public ProcessMessageOperationInformation withMessageService(String messageService) {
        this.messageService = messageService;
        return this;
    }

    public String getMessageService() {
        return messageService;
    }

    public ProcessMessageOperationInformation withMessageType(String messageType) {
        this.messageType = messageType;
        return this;
    }

    public String getMessageType() {
        return messageType;
    }

    public ProcessMessageOperationInformation withSpanOperationType(SpanOperationType spanOperationType) {
        this.spanOperationType = spanOperationType;
        return this;
    }

    public ProcessMessageOperationInformation withOperationIdentifier(String operationIdentifier) {
        this.operationIdentifier = operationIdentifier;
        return this;
    }

    public ProcessMessageOperationInformation withProcessingIdentifier(String processingIdentifier) {
        this.processingIdentifier = processingIdentifier;
        return this;
    }

    public ProcessMessageOperationInformation withModuleName(String moduleName) {
        this.moduleName = moduleName;
        return this;
    }

    public ProcessMessageOperationInformation withApplicationName(String applicationName) {
        this.applicationName = applicationName;
        return this;
    }

    public ProcessMessageOperationInformation withApplicationId(String applicationId) {
        this.applicationId = applicationId;
        return this;
    }

    public ProcessMessageOperationInformation withDeploymentId(String deploymentId) {
        this.deploymentId = deploymentId;
        return this;
    }

    public ProcessMessageOperationInformation withManifestId(String manifestId) {
        this.manifestId = manifestId;
        return this;
    }

    public ProcessMessageOperationInformation withOwnerId(String ownerId) {
        this.ownerId = ownerId;
        return this;
    }

    public ProcessMessageOperationInformation withContextualOwnerId(String contextualOwnerId) {
        this.contextualOwnerId = contextualOwnerId;
        return this;
    }

    public ProcessMessageOperationInformation withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    public ProcessMessageOperationInformation withVertxHeaders(Iterable<Map.Entry<String, String>> vertxHeaders) {
        this.vertxHeaders = vertxHeaders;
        return this;
    }

    public ProcessMessageOperationInformation withInternalRequestHeaders(
            HeadersInternalRequestHeaderV2 internalRequestHeaders) {
        this.internalRequestHeaders = internalRequestHeaders;
        return this;
    }
}