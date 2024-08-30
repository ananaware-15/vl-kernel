package com.tracelink.dnp.sdk.tracing.operation.impl;

import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformationBuilder;

public class ProcessEventOperationInformation extends OperationInformation {

    private String eventPrefix;

    /**
     * Create a new ProcessEventOperation.
     */
    public ProcessEventOperationInformation(OperationInformationBuilder operationBuilder) {
        super(operationBuilder);
        this.eventPrefix = operationBuilder.getOperationIdentifier();
    }

    /** Getters and Setters */

    public ProcessEventOperationInformation withEventPrefix(String eventPrefix) {
        this.eventPrefix = eventPrefix;
        return this;
    }

    public String getEventPrefix() {
        return eventPrefix;
    }
}
