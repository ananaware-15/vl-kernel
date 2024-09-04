package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import static org.apache.commons.lang3.StringUtils.defaultString;

@JsClass(displayName = "S3PutObjectResponse",
        description = "Information about an item that was just copied to S3")
public class JsPutObjectResponse {
    private String etag;
    private String expiration;
    private String versionId;

    /**
     * Build a new JsPutObjectResponse from an AWS response.
     *
     * @param putObjectResponse - AWS response
     * @return new JsPutObjectResponse
     */
    public static JsPutObjectResponse fromAwsResponse(PutObjectResponse putObjectResponse) {
        return new JsPutObjectResponse()
                .withEtag(defaultString(putObjectResponse.eTag()))
                .withExpiration(defaultString(putObjectResponse.expiration()))
                .withVersionId(defaultString(putObjectResponse.versionId()));
    }

    @JsonProperty("eTag")
    @JsProperty(name = "eTag",
            description = "Object eTag",
            type = String.class)
    public String getEtag() {
        return etag;
    }

    @JsonProperty("eTag")
    public void setEtag(String etag) {
        this.etag = etag;
    }

    public JsPutObjectResponse withEtag(String etag) {
        this.etag = etag;
        return this;
    }

    @JsonProperty("expiration")
    @JsProperty(name = "expiration",
            description = "Object expiration",
            type = String.class)
    public String getExpiration() {
        return expiration;
    }

    public void setExpiration(String expiration) {
        this.expiration = expiration;
    }

    public JsPutObjectResponse withExpiration(String expiration) {
        this.expiration = expiration;
        return this;
    }

    @JsonProperty("versionId")
    @JsProperty(name = "versionId",
            description = "Object version ID",
            type = String.class)
    public String getVersionId() {
        return versionId;
    }

    public void setVersionId(String versionId) {
        this.versionId = versionId;
    }

    public JsPutObjectResponse withVersionId(String versionId) {
        this.versionId = versionId;
        return this;
    }
}
