package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.utils.functional.Try;

public enum ImplicitCacheMetricsEnum implements WorldviewMetricsEnum {
    GET_WITH_LOADER_INVOKE,
    QUERY_WITH_LOADER_INVOKE,
    LOCKING_DELETE_INVOKE;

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
