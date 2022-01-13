package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.worldview.result.ElasticsearchValidationResult;
import java.util.List;

public class ElasticsearchValidationException extends BadRequestException {

    private List<ElasticsearchValidationResult> failedItems;

    public ElasticsearchValidationException(String msg, List<ElasticsearchValidationResult> failedItems) {
        super(msg);
        this.failedItems = failedItems;
    }

    public List<ElasticsearchValidationResult> getFailedItems() {
        return failedItems;
    }
}
