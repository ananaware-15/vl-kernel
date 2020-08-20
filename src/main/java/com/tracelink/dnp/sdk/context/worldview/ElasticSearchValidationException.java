package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.sdk.context.worldview.result.ElasticSearchValidationResult;

import java.util.List;

public class ElasticSearchValidationException extends com.tracelink.dnp.api.exceptions.ValidationException {

    private List<ElasticSearchValidationResult> failedItems;

    public ElasticSearchValidationException(String msg) {
        super(msg);
    }

    public ElasticSearchValidationException(String msg, List<ElasticSearchValidationResult> failedItems) {
        super(msg);
        this.failedItems = failedItems;
    }

    public ElasticSearchValidationException(String msg, Throwable e) {
        super(msg, e);
    }

    public ElasticSearchValidationException(String msg, Throwable e, List<ElasticSearchValidationResult> failedItems) {
        super(msg, e);
        this.failedItems = failedItems;
    }

    public List<ElasticSearchValidationResult> getFailedItems() {
        return failedItems;
    }
}
