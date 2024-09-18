package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedUrlParams;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;

import java.util.Optional;

@JsClass(displayName = "S3PresignedUrlParams", description = "S3 Presigned Url Params")
public class JsS3PresignedUrlParams {
    private String contentDisposition;
    private String contentType;

    /**
     * @param json the jason  to be converted.
     * @return a S3PresignedUrlParams object.
     */
    public static S3PresignedUrlParams toS3PresignedUrlParams(TLJsonObject json) {
        return Optional.ofNullable(json)
                .map(obj -> obj.mapTo(S3PresignedUrlParams.class).getOrElseGet(ex -> null))
                .orElse(null);
    }

    @JsProperty(type = String.class,
            name = "contentDisposition",
            description = "Content-Disposition to be set in the presigned url.")
    @JsonProperty("contentDisposition")
    public String getContentDisposition() {
        return contentDisposition;
    }

    public JsS3PresignedUrlParams withContentDisposition(String contentDisposition) {
        this.contentDisposition = contentDisposition;
        return this;
    }

    @JsProperty(type = String.class,
            name = "contentType",
            description = "Content-Type to be set in the presigned url.")
    @JsonProperty("contentType")
    public String getContentType() {
        return contentType;
    }

    public JsS3PresignedUrlParams withContentType(String contentType) {
        this.contentType = contentType;
        return this;
    }
}
