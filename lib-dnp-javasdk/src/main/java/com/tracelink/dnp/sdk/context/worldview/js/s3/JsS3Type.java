package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnum;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnumValue;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Arrays;

@JsEnum(displayName = "S3Type",
        description = "S3 compartment type",
        values = {
                @JsEnumValue(name = "EPHEMERAL", value = "EPHEMERAL"),
                @JsEnumValue(name = "DYNAMIC", value = "DYNAMIC"),
                @JsEnumValue(name = "STATIC", value = "STATIC"),
                @JsEnumValue(name = "COMMON", value = "COMMON"),
                @JsEnumValue(name = "ARCHIVE", value = "ARCHIVE"),
                @JsEnumValue(name = "TRANSFER", value = "TRANSFER"),
                @JsEnumValue(name = "QUARANTINE", value = "QUARANTINE")
        })
public class JsS3Type {

    private static final String S3TYPE_FAIL_FORMAT = "Invalid S3Type '%s', expecting one of "
            + Arrays.toString(S3TypeEnum.values());

    private static final String ESINDEXTYPE_FAIL_FORMAT = "Invalid S3Type '%s', expecting one of "
            + Arrays.toString(ESIndexTypeEnum.values());

    /**
     * Convert from String to S3TypeEnum.
     *
     * @param s3Type - User input
     * @return S3TypeEnum
     */
    public static S3TypeEnum convert(String s3Type) {
        return Try.ofNullable(s3Type)
                .map(String::toUpperCase)
                .map(S3TypeEnum::valueOf)
                .orElseThrow(ex -> new IllegalArgumentException(String.format(S3TYPE_FAIL_FORMAT, s3Type)));
    }

    /**
     * Convert from String to ESIndexTypeEnum.
     *
     * @param esIndexTypeEnum - User input
     * @return S3TypeEnum
     */
    public static ESIndexTypeEnum convertStringIndexValueToEnum(String esIndexTypeEnum) {
        return Try.ofNullable(esIndexTypeEnum)
                .map(String::toUpperCase)
                .map(ESIndexTypeEnum::valueOf)
                .orElseThrow(ex -> new IllegalArgumentException(String.format(ESINDEXTYPE_FAIL_FORMAT,
                        esIndexTypeEnum)));
    }
}
