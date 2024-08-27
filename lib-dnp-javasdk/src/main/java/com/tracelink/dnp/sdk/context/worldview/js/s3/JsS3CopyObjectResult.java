package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import software.amazon.awssdk.services.s3.model.CopyObjectResult;

import java.time.Instant;
import java.util.Optional;

@JsClass(displayName = "S3CopyObjectResult",
        description = "S3 copy object result")
public class JsS3CopyObjectResult {
    private static final long serialVersionUID = 1L;
    private String etag;
    private Instant lastModified;

    /**
     * Build a new JsS3CopyObjectResult from an AWS response.
     *
     * @param s3CopyObjectResult - AWS response
     * @return new JsS3CopyObjectResult
     */
    public static JsS3CopyObjectResult fromAwsResponse(
            CopyObjectResult s3CopyObjectResult) {
        return new JsS3CopyObjectResult()
                .withLastModified(s3CopyObjectResult.lastModified())
                .withEtag(s3CopyObjectResult.eTag());
    }

    public static long getSerialVersionUID() {
        return serialVersionUID;
    }

    @JsProperty(type = String.class,
            name = "eTag",
            description = "The eTag")
    @JsonProperty("eTag")
    public String getEtag() {
        return etag;
    }

    public JsS3CopyObjectResult withEtag(String etag) {
        this.etag = etag;
        return this;
    }

    @JsProperty(type = String.class,
            name = "lastModified",
            description = "The lastModified")
    @JsonProperty("lastModified")
    public Instant getLastModified() {
        return lastModified;
    }

    public JsS3CopyObjectResult withLastModified(Instant lastModified) {
        this.lastModified = lastModified;
        return this;
    }

    private String toString(Instant instant) {
        return Optional.ofNullable(instant).map(Instant::toString).orElse(null);
    }
}
