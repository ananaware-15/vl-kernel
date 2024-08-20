package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;

@JsClass(displayName = "S3CompleteMultipartUploadResponse",
        description = " The S3 equivalent of CompleteMultipartUploadResponse")
public class JsCompleteMultipartUploadResponse {
    private String location;
    private String bucket;
    private String key;
    private String expiration;
    private String etag;
    private String serverSideEncryption;
    private String versionId;
    private String ssekmsKeyId;
    private String requestCharged;

    /**
     * Build a new JsCompleteMultipartUploadResponse from an AWS response.
     *
     * @param completeMultipartUploadResponse - AWS response
     * @return new JsCreateMultipartUploadResponse
     */
    public static JsCompleteMultipartUploadResponse fromAwsResponse(
            CompleteMultipartUploadResponse completeMultipartUploadResponse) {
        return new JsCompleteMultipartUploadResponse()
                .withLocation(completeMultipartUploadResponse.location())
                .withBucket(completeMultipartUploadResponse.bucket())
                .withKey(completeMultipartUploadResponse.key())
                .withExpiration(completeMultipartUploadResponse.expiration())
                .withEtag(completeMultipartUploadResponse.eTag())
                .withServerSideEncryption(completeMultipartUploadResponse.serverSideEncryptionAsString())
                .withVersionId(completeMultipartUploadResponse.versionId())
                .withSsekmsKeyId(completeMultipartUploadResponse.ssekmsKeyId())
                .withRequestCharged(completeMultipartUploadResponse.requestChargedAsString());
    }


    @JsProperty(type = String.class,
            name = "location",
            description = "The location.")
    @JsonProperty("location")
    public String getLocation() {
        return location;
    }

    public JsCompleteMultipartUploadResponse withLocation(String location) {
        this.location = location;
        return this;
    }

    @JsProperty(type = String.class,
            name = "bucket",
            description = "The bucket.")
    @JsonProperty("bucket")
    public String getBucket() {
        return bucket;
    }

    public JsCompleteMultipartUploadResponse withBucket(String bucket) {
        this.bucket = bucket;
        return this;
    }

    @JsProperty(type = String.class,
            name = "key",
            description = "The key.")
    @JsonProperty("key")
    public String getKey() {
        return key;
    }

    public JsCompleteMultipartUploadResponse withKey(String key) {
        this.key = key;
        return this;
    }

    @JsProperty(type = String.class,
            name = "expiration",
            description = "The expiration.")
    @JsonProperty("expiration")
    public String getExpiration() {
        return expiration;
    }

    public JsCompleteMultipartUploadResponse withExpiration(String expiration) {
        this.expiration = expiration;
        return this;
    }

    @JsProperty(type = String.class,
            name = "etag",
            description = "The etag.")
    @JsonProperty("eTag")
    public String getEtag() {
        return etag;
    }

    public JsCompleteMultipartUploadResponse withEtag(String etag) {
        this.etag = etag;
        return this;
    }

    @JsProperty(type = String.class,
            name = "serverSideEncryption",
            description = "The serverSideEncryption.")
    @JsonProperty("serverSideEncryption")
    public String getServerSideEncryption() {
        return serverSideEncryption;
    }

    public JsCompleteMultipartUploadResponse withServerSideEncryption(String serverSideEncryption) {
        this.serverSideEncryption = serverSideEncryption;
        return this;
    }

    @JsProperty(type = String.class,
            name = "versionId",
            description = "The versionId.")
    @JsonProperty("versionId")
    public String getVersionId() {
        return versionId;
    }

    public JsCompleteMultipartUploadResponse withVersionId(String versionId) {
        this.versionId = versionId;
        return this;
    }

    @JsProperty(type = String.class,
            name = "ssekmsKeyId",
            description = "The ssekmsKeyId.")
    @JsonProperty("ssekmsKeyId")
    public String getSsekmsKeyId() {
        return ssekmsKeyId;
    }

    public JsCompleteMultipartUploadResponse withSsekmsKeyId(String ssekmsKeyId) {
        this.ssekmsKeyId = ssekmsKeyId;
        return this;
    }

    @JsProperty(type = String.class,
            name = "requestCharged",
            description = "The requestCharged.")
    @JsonProperty("requestCharged")
    public String getRequestCharged() {
        return requestCharged;
    }

    public JsCompleteMultipartUploadResponse withRequestCharged(String requestCharged) {
        this.requestCharged = requestCharged;
        return this;
    }
}
