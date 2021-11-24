package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.utils.functional.Try;

public enum ElasticsearchMetricsEnum implements WorldviewMetricsEnum {
    CREATE,
    UPDATE,
    INDEX,
    GET,
    DELETE,
    SEARCH;

    @Override
    public WorldviewMetricsEnum getSuccessEnum() {
        // yet to implement this feature, this is just a placeholder for now
        return null;
    }

    @Override
    public WorldviewMetricsEnum getFailureEnum() {
        // yet to implement this feature, this is just a placeholder for now
        return null;
    }
}
