package com.tracelink.dnp.sdk.tracing.operation;

import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessEventOperationInformation;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.NotImplementedException;

import java.util.Map;

public class OperationInformationBuilder {

    private SpanOperationType spanOperationType;
    private String operationIdentifier; // ex. event prefix, message prefix, etc.
    private String moduleName;
    private String applicationName;
    private String applicationId;
    private String deploymentId;
    private String manifestId;
    private String ownerId;
    private String contextualOwnerId;
    private String licensePlate;
    private Map<String, String> headers;

    /**
     * Create a new OperationBuilder.
     */
    public OperationInformationBuilder() {
    }

    /**
     * Build a new Operation.
     *
     * @return new Operation
     */
    public Try<OperationInformation> build() {
        if (spanOperationType == SpanOperationType.PROCESS_EVENT) {
            return Try.success(new ProcessEventOperationInformation(this));
        } else {
            return Try.failure(new NotImplementedException("Desired span operation type not implemented."));
        }
    }

    /** Getters and Setters */

    public OperationInformationBuilder withSpanOperationType(SpanOperationType spanOperationType) {
        this.spanOperationType = spanOperationType;
        return this;
    }

    public SpanOperationType getSpanOperationType() {
        return spanOperationType;
    }

    public OperationInformationBuilder withOperationIdentifier(String operationIdentifier) {
        this.operationIdentifier = operationIdentifier;
        return this;
    }

    public String getOperationIdentifier() {
        return operationIdentifier;
    }

    public OperationInformationBuilder withModuleName(String moduleName) {
        this.moduleName = moduleName;
        return this;
    }

    public String getModuleName() {
        return moduleName;
    }

    public OperationInformationBuilder withApplicationName(String applicationName) {
        this.applicationName = applicationName;
        return this;
    }

    public String getApplicationName() {
        return applicationName;
    }

    public OperationInformationBuilder withApplicationId(String applicationId) {
        this.applicationId = applicationId;
        return this;
    }

    public String getApplicationId() {
        return applicationId;
    }

    public OperationInformationBuilder withDeploymentId(String deploymentId) {
        this.deploymentId = deploymentId;
        return this;
    }

    public String getDeploymentId() {
        return deploymentId;
    }

    public OperationInformationBuilder withManifestId(String manifestId) {
        this.manifestId = manifestId;
        return this;
    }

    public String getManifestId() {
        return manifestId;
    }

    public OperationInformationBuilder withOwnerId(String ownerId) {
        this.ownerId = ownerId;
        return this;
    }

    public String getOwnerId() {
        return ownerId;
    }

    public OperationInformationBuilder withContextualOwnerId(String contextualOwnerId) {
        this.contextualOwnerId = contextualOwnerId;
        return this;
    }

    public String getContextualOwnerId() {
        return contextualOwnerId;
    }

    public OperationInformationBuilder withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    public String getLicensePlate() {
        return licensePlate;
    }

    public OperationInformationBuilder withHeaders(Map<String, String> headers) {
        this.headers = headers;
        return this;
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
