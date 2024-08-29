package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.CopyObjectResult;

@JsClass(displayName = "S3CopyObjectResponse",
        description = " S3 copy object response")
public class JsS3CopyObjectResponse {

    private JsS3CopyObjectResult copyObjectResult;
    private String expiration;
    private String copySourceVersionId;
    private String versionId;
    private String serverSideEncryption;
    private String sseCustomerAlgorithm;
    private String sseCustomerKeyMD5;
    private String ssekmsKeyId;
    private String ssekmsEncryptionContext;
    private String requestCharged;

    /**
     * Build a new JsS3CopyObjectResponse from an AWS response.
     *
     * @param s3CopyObjectResponse - AWS response
     * @return new JsS3CopyObjectResponse
     */
    public static JsS3CopyObjectResponse fromAwsResponse(
            CopyObjectResponse s3CopyObjectResponse) {
        return new JsS3CopyObjectResponse()
                .withCopyObjectResult(s3CopyObjectResponse.copyObjectResult())
                .withExpiration(s3CopyObjectResponse.expiration())
                .withCopySourceVersionId(s3CopyObjectResponse.copySourceVersionId())
                .withVersionId(s3CopyObjectResponse.versionId())
                .withServerSideEncryption(s3CopyObjectResponse.serverSideEncryptionAsString())
                .withSseCustomerAlgorithm(s3CopyObjectResponse.sseCustomerAlgorithm())
                .withSseCustomerKeyMD5(s3CopyObjectResponse.sseCustomerKeyMD5())
                .withSsekmsKeyId(s3CopyObjectResponse.ssekmsKeyId())
                .withSsekmsEncryptionContext(s3CopyObjectResponse.ssekmsEncryptionContext())
                .withRequestCharged(s3CopyObjectResponse.requestChargedAsString());
    }

    @JsProperty(type = JsS3CopyObjectResult.class,
            name = "copyObjectResult",
            description = "The copyObjectResult")
    @JsonProperty("copyObjectResult")
    public JsS3CopyObjectResult getCopyObjectResult() {
        return copyObjectResult;
    }

    public JsS3CopyObjectResponse withCopyObjectResult(CopyObjectResult copyObjectResult) {
        this.copyObjectResult = JsS3CopyObjectResult.fromAwsResponse(copyObjectResult);
        return this;
    }

    @JsProperty(type = String.class,
            name = "expiration",
            description = "The expiration")
    @JsonProperty("expiration")
    public String getExpiration() {
        return expiration;
    }

    public JsS3CopyObjectResponse withExpiration(String expiration) {
        this.expiration = expiration;
        return this;
    }

    @JsProperty(type = String.class,
            name = "copySourceVersionId",
            description = "The copySourceVersionId")
    @JsonProperty("copySourceVersionId")
    public String getCopySourceVersionId() {
        return copySourceVersionId;
    }

    public JsS3CopyObjectResponse withCopySourceVersionId(String copySourceVersionId) {
        this.copySourceVersionId = copySourceVersionId;
        return this;
    }

    @JsProperty(type = String.class,
            name = "versionId",
            description = "The versionId")
    @JsonProperty("versionId")
    public String getVersionId() {
        return versionId;
    }

    public JsS3CopyObjectResponse withVersionId(String versionId) {
        this.versionId = versionId;
        return this;
    }

    @JsProperty(type = String.class,
            name = "serverSideEncryption",
            description = "The server Side Encryption")
    @JsonProperty("serverSideEncryption")
    public String getServerSideEncryption() {
        return serverSideEncryption;
    }

    public JsS3CopyObjectResponse withServerSideEncryption(String serverSideEncryption) {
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

    public JsS3CopyObjectResponse withSseCustomerAlgorithm(String sseCustomerAlgorithm) {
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

    public JsS3CopyObjectResponse withSseCustomerKeyMD5(String sseCustomerKeyMD5) {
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

    public JsS3CopyObjectResponse withSsekmsKeyId(String ssekmsKeyId) {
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

    public JsS3CopyObjectResponse withSsekmsEncryptionContext(String ssekmsEncryptionContext) {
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

    public JsS3CopyObjectResponse withRequestCharged(String requestCharged) {
        this.requestCharged = requestCharged;
        return this;
    }
}
