package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.tracelink.dnp.api.context.worldview.elasticsearch.ESTypeEnum;
import com.tracelink.dnp.sdk.annotations.js.JsEnum;
import com.tracelink.dnp.sdk.annotations.js.JsEnumValue;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Arrays;

@JsEnum(displayName = "ESType",
        description = "ES compartment type",
        values = {
                @JsEnumValue(name = "WRITE_ONCE", value = "WRITE_ONCE"),
                @JsEnumValue(name = "MUTABLE", value = "MUTABLE")
        })
public class JsESType {

    private static final String ESTYPE_FAIL_FORMAT = "Invalid ESType '%s', expecting one of "
            + Arrays.toString(ESTypeEnum.values());

    /**
     * Convert from String to ESTypeEnum.
     *
     * @param esType - User input
     * @return ESTypeEnum
     */
    public static ESTypeEnum convert(String esType) {
        return Try.ofNullable(esType)
                .map(String::toUpperCase)
                .map(ESTypeEnum::valueOf)
                .orElseThrow(ex -> new IllegalArgumentException(String.format(ESTYPE_FAIL_FORMAT, esType)));
    }
}
