package com.tracelink.dnp.sdk.tracing.operation.impl;

import com.tracelink.dnp.sdk.tracing.operation.Operation;
import com.tracelink.dnp.sdk.tracing.operation.OperationBuilder;

public class ProcessEventOperation extends Operation {

    private String eventPrefix;

    /**
     * Create a new ProcessEventOperation.
     */
    public ProcessEventOperation(OperationBuilder operationBuilder) {
        super(operationBuilder);
        this.eventPrefix = operationBuilder.getOperationIdentifier();
    }

    /** Getters and Setters */

    public ProcessEventOperation withEventPrefix(String eventPrefix) {
        this.eventPrefix = eventPrefix;
        return this;
    }

    public String getEventPrefix() {
        return eventPrefix;
    }
}
