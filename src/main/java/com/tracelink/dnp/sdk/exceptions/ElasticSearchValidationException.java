package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.sdk.context.worldview.result.ElasticsearchValidationResult;

import java.util.List;

public class ElasticsearchValidationException extends com.tracelink.dnp.api.exceptions.ValidationException {

    private List<ElasticsearchValidationResult> failedItems;

    public ElasticsearchValidationException(String msg) {
        super(msg);
    }

    public ElasticsearchValidationException(String msg, List<ElasticsearchValidationResult> failedItems) {
        super(msg);
        this.failedItems = failedItems;
    }

    public ElasticsearchValidationException(String msg, Throwable throwable) {
        super(msg, throwable);
    }

    public ElasticsearchValidationException(String msg, Throwable throwable,
                                            List<ElasticsearchValidationResult> failedItems) {
        super(msg, throwable);
        this.failedItems = failedItems;
    }

    public List<ElasticsearchValidationResult> getFailedItems() {
        return failedItems;
    }
}
