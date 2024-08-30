package com.tracelink.dnp.sdk.tracing.operation;

import java.util.Map;

public abstract class OperationInformation {

    private final OperationInformationBuilder.SpanOperationType spanOperationType;
    private final String operationIdentifier; // ex. event prefix, message prefix, etc.
    private final String moduleName;
    private final String applicationName;
    private final String applicationId;
    private final String deploymentId;
    private final String manifestId;
    private final String ownerId;
    private final String contextualOwnerId;
    private final String licensePlate;
    private final Map<String, String> headers;

    protected OperationInformation(OperationInformationBuilder operationBuilder) {
        this.spanOperationType = operationBuilder.getSpanOperationType();
        this.operationIdentifier = operationBuilder.getOperationIdentifier();
        this.moduleName = operationBuilder.getModuleName();
        this.applicationName = operationBuilder.getApplicationName();
        this.applicationId = operationBuilder.getApplicationId();
        this.deploymentId = operationBuilder.getDeploymentId();
        this.manifestId = operationBuilder.getManifestId();
        this.ownerId = operationBuilder.getOwnerId();
        this.contextualOwnerId = operationBuilder.getContextualOwnerId();
        this.licensePlate = operationBuilder.getLicensePlate();
        this.headers = operationBuilder.getHeaders();
    }

    /** Getters */

    public OperationInformationBuilder.SpanOperationType getSpanOperationType() {
        return spanOperationType;
    }

    public String getOperationIdentifier() {
        return operationIdentifier;
    }

    public String getModuleName() {
        return moduleName;
    }

    public String getApplicationName() {
        return applicationName;
    }

    public String getApplicationId() {
        return applicationId;
    }

    public String getDeploymentId() {
        return deploymentId;
    }

    public String getManifestId() {
        return manifestId;
    }

    public String getOwnerId() {
        return ownerId;
    }

    public String getContextualOwnerId() {
        return contextualOwnerId;
    }

    public String getLicensePlate() {
        return licensePlate;
    }

    public Map<String, String> getHeaders() {
        return headers;
    }
}
