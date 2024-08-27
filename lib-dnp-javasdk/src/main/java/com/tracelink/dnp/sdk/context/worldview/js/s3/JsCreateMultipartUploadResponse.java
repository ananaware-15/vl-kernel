package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;

import java.time.Instant;
import java.util.Optional;

@JsClass(displayName = "S3CreateMultipartUploadResponse",
        description = " The S3 equivalent of CreateMultipartUploadResponse")
public class JsCreateMultipartUploadResponse {
    private String abortDate;
    private String abortRuleId;
    private String bucket;
    private String key;
    private String uploadId;
    private String serverSideEncryption;
    private String sseCustomerAlgorithm;
    private String sseCustomerKeyMD5;
    private String ssekmsKeyId;
    private String ssekmsEncryptionContext;
    private String requestCharged;

    /**
     * Build a new JsCreateMultipartUploadResponse from an AWS response.
     *
     * @param createMultipartUploadResponse - AWS response
     * @return new JsCreateMultipartUploadResponse
     */
    public static JsCreateMultipartUploadResponse fromAwsResponse(
            CreateMultipartUploadResponse createMultipartUploadResponse) {
        return new JsCreateMultipartUploadResponse()
                .withAbortDate(toString(createMultipartUploadResponse.abortDate()))
                .withAbortRuleId(createMultipartUploadResponse.abortRuleId())
                .withBucket(createMultipartUploadResponse.bucket())
                .withKey(createMultipartUploadResponse.key())
                .withUploadId(createMultipartUploadResponse.uploadId())
                .withServerSideEncryption(createMultipartUploadResponse.serverSideEncryptionAsString())
                .withSseCustomerAlgorithm(createMultipartUploadResponse.sseCustomerAlgorithm())
                .withSseCustomerKeyMD5(createMultipartUploadResponse.sseCustomerKeyMD5())
                .withSsekmsKeyId(createMultipartUploadResponse.ssekmsKeyId())
                .withSsekmsEncryptionContext(createMultipartUploadResponse.ssekmsEncryptionContext())
                .withRequestCharged(createMultipartUploadResponse.requestChargedAsString());
    }

    @JsProperty(type = String.class,
            name = "abortDate",
            description = "the abort date")
    @JsonProperty("abortDate")
    public String getAbortDate() {
        return abortDate;
    }

    public JsCreateMultipartUploadResponse withAbortDate(String abortDate) {
        this.abortDate = abortDate;
        return this;
    }

    @JsProperty(type = String.class,
            name = "abortRuleId",
            description = "The abort rule Id")
    @JsonProperty("abortRuleId")
    public String getAbortRuleId() {
        return abortRuleId;
    }

    public JsCreateMultipartUploadResponse withAbortRuleId(String abortRuleId) {
        this.abortRuleId = abortRuleId;
        return this;
    }

    @JsProperty(type = String.class,
            name = "bucket",
            description = "The bucket name")
    @JsonProperty("bucket")
    public String getBucket() {
        return bucket;
    }

    public JsCreateMultipartUploadResponse withBucket(String bucket) {
        this.bucket = bucket;
        return this;
    }

    @JsProperty(type = String.class,
            name = "key",
            description = "The key name")
    @JsonProperty("key")
    public String getKey() {
        return key;
    }

    public JsCreateMultipartUploadResponse withKey(String key) {
        this.key = key;
        return this;
    }

    @JsProperty(type = String.class,
            name = "uploadId",
            description = "The upload Id")
    @JsonProperty("uploadId")
    public String getUploadId() {
        return uploadId;
    }

    public JsCreateMultipartUploadResponse withUploadId(String uploadId) {
        this.uploadId = uploadId;
        return this;
    }

    @JsProperty(type = String.class,
            name = "serverSideEncryption",
            description = "The server Side Encryption")
    @JsonProperty("serverSideEncryption")
    public String getServerSideEncryption() {
        return serverSideEncryption;
    }

    public JsCreateMultipartUploadResponse withServerSideEncryption(String serverSideEncryption) {
        this.serverSideEncryption = serverSideEncryption;
        return this;
    }

    @JsProperty(type = String.class,
            name = "sseCustomerAlgorithm",
            description = "The sse customer algorithm")
    @JsonProperty("sseCustomerAlgorithm")
    public String getSseCustomerAlgorithm() {
        return sseCustomerAlgorithm;
    }

    public JsCreateMultipartUploadResponse withSseCustomerAlgorithm(String sseCustomerAlgorithm) {
        this.sseCustomerAlgorithm = sseCustomerAlgorithm;
        return this;
    }

    @JsProperty(type = String.class,
            name = "sseCustomerKeyMD5",
            description = "The sse customer key MD5")
    @JsonProperty("sseCustomerKeyMD5")
    public String getSseCustomerKeyMD5() {
        return sseCustomerKeyMD5;
    }

    public JsCreateMultipartUploadResponse withSseCustomerKeyMD5(String sseCustomerKeyMD5) {
        this.sseCustomerKeyMD5 = sseCustomerKeyMD5;
        return this;
    }

    @JsProperty(type = String.class,
            name = "ssekmsKeyId",
            description = "The sse kms key Id")
    @JsonProperty("ssekmsKeyId")
    public String getSsekmsKeyId() {
        return ssekmsKeyId;
    }

    public JsCreateMultipartUploadResponse withSsekmsKeyId(String ssekmsKeyId) {
        this.ssekmsKeyId = ssekmsKeyId;
        return this;
    }

    @JsProperty(type = String.class,
            name = "ssekmsEncryptionContext",
            description = "The sse kms encryption context")
    @JsonProperty("ssekmsEncryptionContext")
    public String getSsekmsEncryptionContext() {
        return ssekmsEncryptionContext;
    }

    public JsCreateMultipartUploadResponse withSsekmsEncryptionContext(String ssekmsEncryptionContext) {
        this.ssekmsEncryptionContext = ssekmsEncryptionContext;
        return this;
    }

    @JsProperty(type = String.class,
            name = "requestCharged",
            description = "The request charged")
    @JsonProperty("requestCharged")
    public String getRequestCharged() {
        return requestCharged;
    }

    public JsCreateMultipartUploadResponse withRequestCharged(String requestCharged) {
        this.requestCharged = requestCharged;
        return this;
    }

    private static String toString(Instant instant) {
        return Optional.ofNullable(instant).map(Instant::toString).orElse(null);
    }
}
