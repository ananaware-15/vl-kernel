package com.tracelink.dnp.sdk.context.worldview.common;

public enum ImplicitCacheMetricsEnum implements WorldviewMetricsEnum {
    GET_WITH_LOADER_INVOKE,
    GET_WITH_LOADER_ACCESS_CONTROL_CHECK,
    QUERY_WITH_LOADER_INVOKE,
    LOCKING_DELETE_INVOKE;
}
