package com.tracelink.dnp.sdk.tracing.operation.impl;

import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;

import java.util.Map;

public class ProcessEventOperationInformation extends OperationInformation {

    private String eventPrefix;

    /**
     * Create a new ProcessEventOperation.
     */
    public ProcessEventOperationInformation() {
        super();
    }

    /** Getters and Setters */

    public ProcessEventOperationInformation withEventPrefix(String eventPrefix) {
        this.eventPrefix = eventPrefix;
        return this;
    }

    public String getEventPrefix() {
        return eventPrefix;
    }

    public ProcessEventOperationInformation withSpanOperationType(SpanOperationType spanOperationType) {
        this.spanOperationType = spanOperationType;
        return this;
    }

    public ProcessEventOperationInformation withOperationIdentifier(String operationIdentifier) {
        this.operationIdentifier = operationIdentifier;
        return this;
    }

    public ProcessEventOperationInformation withModuleName(String moduleName) {
        this.moduleName = moduleName;
        return this;
    }

    public ProcessEventOperationInformation withApplicationName(String applicationName) {
        this.applicationName = applicationName;
        return this;
    }

    public ProcessEventOperationInformation withApplicationId(String applicationId) {
        this.applicationId = applicationId;
        return this;
    }

    public ProcessEventOperationInformation withDeploymentId(String deploymentId) {
        this.deploymentId = deploymentId;
        return this;
    }

    public ProcessEventOperationInformation withManifestId(String manifestId) {
        this.manifestId = manifestId;
        return this;
    }

    public ProcessEventOperationInformation withOwnerId(String ownerId) {
        this.ownerId = ownerId;
        return this;
    }

    public ProcessEventOperationInformation withContextualOwnerId(String contextualOwnerId) {
        this.contextualOwnerId = contextualOwnerId;
        return this;
    }

    public ProcessEventOperationInformation withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    public ProcessEventOperationInformation withHeaders(Map<String, String> headers) {
        this.headers = headers;
        return this;
    }
}
