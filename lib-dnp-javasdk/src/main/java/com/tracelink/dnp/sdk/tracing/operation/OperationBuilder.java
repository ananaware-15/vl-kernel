package com.tracelink.dnp.sdk.tracing.operation;

import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessEventOperation;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.NotImplementedException;

public class OperationBuilder {

    private SpanOperationType spanOperationType;
    private String operationIdentifier; // ex. event prefix, message prefix, etc.
    private String moduleName;
    private String applicationName;
    private String applicationId;
    private String manifestId;
    private String ownerId;
    private String contextualOwnerId;
    private String licensePlate;

    /**
     * Create a new OperationBuilder.
     */
    public OperationBuilder() {
    }

    /**
     * Build a new Operation.
     *
     * @return new Operation
     */
    public Try<Operation> build() {
        if (spanOperationType == SpanOperationType.PROCESS_EVENT) {
            return Try.success(new ProcessEventOperation(this));
        } else {
            return Try.failure(new NotImplementedException("Desired span operation type not implemented."));
        }
    }

    /** Getters and Setters */

    public OperationBuilder withSpanOperationType(SpanOperationType spanOperationType) {
        this.spanOperationType = spanOperationType;
        return this;
    }

    public SpanOperationType getSpanOperationType() {
        return spanOperationType;
    }

    public OperationBuilder withOperationIdentifier(String operationIdentifier) {
        this.operationIdentifier = operationIdentifier;
        return this;
    }

    public String getOperationIdentifier() {
        return operationIdentifier;
    }

    public OperationBuilder withModuleName(String moduleName) {
        this.moduleName = moduleName;
        return this;
    }

    public String getModuleName() {
        return moduleName;
    }

    public OperationBuilder withApplicationName(String applicationName) {
        this.applicationName = applicationName;
        return this;
    }

    public String getApplicationName() {
        return applicationName;
    }

    public OperationBuilder withApplicationId(String applicationId) {
        this.applicationId = applicationId;
        return this;
    }

    public String getApplicationId() {
        return applicationId;
    }

    public OperationBuilder withManifestId(String manifestId) {
        this.manifestId = manifestId;
        return this;
    }

    public String getManifestId() {
        return manifestId;
    }

    public OperationBuilder withOwnerId(String ownerId) {
        this.ownerId = ownerId;
        return this;
    }

    public String getOwnerId() {
        return ownerId;
    }

    public OperationBuilder withContextualOwnerId(String contextualOwnerId) {
        this.contextualOwnerId = contextualOwnerId;
        return this;
    }

    public String getContextualOwnerId() {
        return contextualOwnerId;
    }

    public OperationBuilder withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    public String getLicensePlate() {
        return licensePlate;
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
