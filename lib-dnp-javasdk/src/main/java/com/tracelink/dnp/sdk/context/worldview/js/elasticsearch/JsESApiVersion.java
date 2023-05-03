package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.tracelink.dnp.api.context.worldview.elasticsearch.ESApiVersionEnum;
import com.tracelink.dnp.sdk.annotations.js.JsEnum;
import com.tracelink.dnp.sdk.annotations.js.JsEnumValue;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Arrays;

@JsEnum(displayName = "ESApiVersion",
        description = "ES api version",
        values = {
                @JsEnumValue(name = "V1", value = "V1"),
                @JsEnumValue(name = "V2", value = "V2")
        })
public class JsESApiVersion {
    private static final String ESINDEXTYPE_FAIL_FORMAT = "Invalid ESApiVersion '%s', expecting one of "
            + Arrays.toString(ESApiVersionEnum.values());

    /**
     * Convert from String to {@link ESApiVersionEnum}.
     *
     * @param esApiVersion - User input
     * @return {@link ESApiVersionEnum}
     */
    public static ESApiVersionEnum convert(String esApiVersion) {
        return Try.ofNullable(esApiVersion)
                .map(String::toUpperCase)
                .map(ESApiVersionEnum::valueOf)
                .orElseThrow(ex -> new IllegalArgumentException(String.format(ESINDEXTYPE_FAIL_FORMAT, esApiVersion)));
    }
}
