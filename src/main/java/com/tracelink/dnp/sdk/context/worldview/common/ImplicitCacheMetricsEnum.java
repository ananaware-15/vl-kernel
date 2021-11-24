package com.tracelink.dnp.sdk.context.worldview.common;

import com.tracelink.dnp.utils.functional.Try;

public enum ImplicitCacheMetricsEnum implements WorldviewMetricsEnum {
    GET_WITH_LOADER_INVOKE,
    QUERY_WITH_LOADER_INVOKE,
    LOCKING_DELETE_INVOKE;

    @Override
    public WorldviewMetricsEnum getSuccessEnum() {
        var errorEnumTry = Try.of(() -> S3MetricsEnum.valueOf(this.toString() + "_SUCCESS"));
        return errorEnumTry.isSuccess() ? errorEnumTry.get() : null;
    }

    @Override
    public WorldviewMetricsEnum getFailureEnum() {
        var errorEnumTry = Try.of(() -> S3MetricsEnum.valueOf(this.toString() + "_FAIL"));
        return errorEnumTry.isSuccess() ? errorEnumTry.get() : null;
    }
}
