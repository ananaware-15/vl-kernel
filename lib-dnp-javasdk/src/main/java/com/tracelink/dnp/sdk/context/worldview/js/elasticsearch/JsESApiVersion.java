package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.tracelink.dnp.api.context.worldview.elasticsearch.ESApiVersionEnum;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnum;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnumValue;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Arrays;

/**
 * This class provides a utility method to convert a string representation of an Elasticsearch API version to
 * an enumerated type {@link ESApiVersionEnum}
 */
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
     * Converts the given Elasticsearch API version string to an enumerated type {@link ESApiVersionEnum}.
     *
     * @param esApiVersion the Elasticsearch API version string to convert.
     * @return {@link ESApiVersionEnum} value corresponding to the given Elasticsearch API version string.
     * @throws IllegalArgumentException if the given Elasticsearch API version string is invalid.
     */
    public static ESApiVersionEnum convert(String esApiVersion) {
        return Try.ofNullable(esApiVersion)
                .map(String::toUpperCase)
                .map(ESApiVersionEnum::valueOf)
                .orElseThrow(ex -> new IllegalArgumentException(String.format(ESINDEXTYPE_FAIL_FORMAT, esApiVersion)));
    }
}
