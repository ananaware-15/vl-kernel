package com.tracelink.dnp.sdk.tracing.operation;

import java.util.Map;

public abstract class OperationInformation {

    protected SpanOperationType spanOperationType;
    protected String operationIdentifier; // ex. event prefix, message prefix, etc.
    protected String moduleName;
    protected String applicationName;
    protected String applicationId;
    protected String deploymentId;
    protected String manifestId;
    protected String ownerId;
    protected String contextualOwnerId;
    protected String licensePlate;
    protected Map<String, String> headers;

    public OperationInformation() {
    }

    /** Getters */

    public SpanOperationType getSpanOperationType() {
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

    /**
     * Type of operation the span corresponds to.
     */
    public enum SpanOperationType {
        SEND_EVENT,
        PROCESS_EVENT,
        PROCESS_MESSAGE
    }
}
