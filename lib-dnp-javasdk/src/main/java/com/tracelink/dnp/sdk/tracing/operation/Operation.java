package com.tracelink.dnp.sdk.tracing.operation;

public abstract class Operation {

    private OperationBuilder.SpanOperationType spanOperationType;
    private String operationIdentifier; // ex. event prefix, message prefix, etc.
    private String moduleName;
    private String applicationName;
    private String applicationId;
    private String manifestId;
    private String ownerId;
    private String contextualOwnerId;
    private String licensePlate;

    protected Operation(OperationBuilder operationBuilder) {
        this.spanOperationType = operationBuilder.getSpanOperationType();
        this.operationIdentifier = operationBuilder.getOperationIdentifier();
        this.moduleName = operationBuilder.getModuleName();
        this.applicationName = operationBuilder.getApplicationName();
        this.applicationId = operationBuilder.getApplicationId();
        this.manifestId = operationBuilder.getManifestId();
        this.ownerId = operationBuilder.getOwnerId();
        this.contextualOwnerId = operationBuilder.getContextualOwnerId();
        this.licensePlate = operationBuilder.getLicensePlate();
    }
}
