package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.tracelink.dnp.polyglot.docs.annotations.JsEnum;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnumValue;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Arrays;

@JsEnum(displayName = "S3PresignedRequestType",
        description = "S3 Presigned Request Type",
        values = {
                @JsEnumValue(name = "GET_OBJECT", value = "GET_OBJECT"),
                @JsEnumValue(name = "PUT_OBJECT", value = "PUT_OBJECT")
        })
public class JsS3PresignedRequestType {

    enum S3PresignedRequestType {
        GET_OBJECT, PUT_OBJECT
    }

    private static final String FAIL_FORMAT = "Invalid S3PresignedRequestType '%s', expecting one of "
            + Arrays.toString(S3PresignedRequestType.values());

    /**
     * Convert from String to S3PresignedRequestType.
     *
     * @param s3PresignedRequestType - User input
     * @return S3PresignedRequestType
     */
    public static S3PresignedRequestType convert(String s3PresignedRequestType) {
        return Try.ofNullable(s3PresignedRequestType)
                .map(String::toUpperCase)
                .map(S3PresignedRequestType::valueOf)
                .orElseThrow(ex -> new IllegalArgumentException(String.format(FAIL_FORMAT, s3PresignedRequestType)));
    }
}
