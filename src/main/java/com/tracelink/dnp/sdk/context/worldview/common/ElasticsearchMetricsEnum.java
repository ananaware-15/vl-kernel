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
        var errorEnumTry = Try.of(() -> S3MetricsEnum.valueOf(this.toString() + "_SUCCESS"));
        return errorEnumTry.isSuccess() ? errorEnumTry.get() : null;
    }

    @Override
    public WorldviewMetricsEnum getFailureEnum() {
        var errorEnumTry = Try.of(() -> S3MetricsEnum.valueOf(this.toString() + "_FAIL"));
        return errorEnumTry.isSuccess() ? errorEnumTry.get() : null;
    }
}
