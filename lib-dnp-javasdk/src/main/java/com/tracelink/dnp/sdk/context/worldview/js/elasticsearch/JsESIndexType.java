package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnum;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnumValue;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Arrays;

@JsEnum(displayName = "ESIndexType",
        description = "ES index type",
        values = {
                @JsEnumValue(name = "WRITE_ONCE", value = "WRITE_ONCE"),
                @JsEnumValue(name = "MUTABLE", value = "MUTABLE")
        })
public class JsESIndexType {

    private static final String ESINDEXTYPE_FAIL_FORMAT = "Invalid ESIndexType '%s', expecting one of "
            + Arrays.toString(ESIndexTypeEnum.values());

    /**
     * Convert from String to ESTypeEnum.
     *
     * @param esIndexType - User input
     * @return ESTypeEnum
     */
    public static ESIndexTypeEnum convert(String esIndexType) {
        return Try.ofNullable(esIndexType)
                .map(String::toUpperCase)
                .map(ESIndexTypeEnum::valueOf)
                .orElseThrow(ex -> new IllegalArgumentException(String.format(ESINDEXTYPE_FAIL_FORMAT, esIndexType)));
    }
}
