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

    public ElasticSearchValidationException(String msg, Throwable throwable) {
        super(msg, throwable);
    }

    public ElasticSearchValidationException(String msg, Throwable throwable,
                                            List<ElasticSearchValidationResult> failedItems) {
        super(msg, throwable);
        this.failedItems = failedItems;
    }

    public List<ElasticSearchValidationResult> getFailedItems() {
        return failedItems;
    }
}
