package com.tracelink.dnp.sdk.context.worldview;

import com.fasterxml.jackson.databind.JsonNode;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewValidationResult;
import com.tracelink.dnp.utils.functional.Try;

import java.util.List;

public class EsSchemaValidationException extends com.tracelink.dnp.api.exceptions.SchemaValidationException {

    private List<WorldviewValidationResult> failedItems;

    public EsSchemaValidationException(String msg) {
        super(msg);
    }

    public EsSchemaValidationException(String msg, List<WorldviewValidationResult> failedItems) {
        super(msg);
        this.failedItems = failedItems;
    }

    public EsSchemaValidationException(String msg, Throwable e) {
        super(msg, e);
    }

    public EsSchemaValidationException(String msg, Throwable e, List<WorldviewValidationResult> failedItems) {
        super(msg, e);
        this.failedItems = failedItems;
    }

    public List<WorldviewValidationResult> getFailedItems() {
        return failedItems;
    }
}
