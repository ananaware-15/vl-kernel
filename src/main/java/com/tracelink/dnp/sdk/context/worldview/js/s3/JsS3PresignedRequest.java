package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedRequest;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import io.vertx.core.json.JsonObject;

import java.util.Optional;

@JsClass(displayName = "JsS3PresignedRequest", description = "The JS equivalent of S3PresignedRequest")
public class JsS3PresignedRequest {

    // mandatory fields for generating a presigned url
    protected String s3Type;
    protected String keyRelative;
    protected int signatureValidityInMins;
    protected String versionId;
    protected JsS3PresignedUrlParams urlParams;

    /**
     * @param json the json to be converted.
     * @return a S3PresignedRequest object.
     */
    public static S3PresignedRequest toS3PresignedRequest(JsonObject json) {
        return Optional.ofNullable(json).map(obj -> obj.mapTo(S3PresignedRequest.class)).orElse(null);
    }

    @JsProperty(type = String.class,
            name = "s3Type",
            description = "The s3 bucket type")
    @JsonProperty("s3Type")
    public String getS3Type() {
        return s3Type;
    }

    public JsS3PresignedRequest withS3Type(String s3Type) {
        this.s3Type = s3Type;
        return this;
    }

    @JsProperty(type = String.class,
            name = "keyRelative",
            description = "The keyRelative")
    @JsonProperty("keyRelative")
    public String getKeyRelative() {
        return keyRelative;
    }

    public JsS3PresignedRequest withKeyRelative(String keyRelative) {
        this.keyRelative = keyRelative;
        return this;
    }

    @JsProperty(type = int.class,
            name = "signatureValidityInMins",
            description = "The signatureValidityInMins")
    @JsonProperty("signatureValidityInMins")
    public int getSignatureValidityInMins() {
        return signatureValidityInMins;
    }

    public JsS3PresignedRequest withSignatureValidityInMins(int signatureValidityInMins) {
        this.signatureValidityInMins = signatureValidityInMins;
        return this;
    }

    @JsProperty(type = String.class,
            name = "versionId",
            description = "The versionId of the object")
    @JsonProperty("versionId")
    public String getVersionId() {
        return versionId;
    }

    public JsS3PresignedRequest withVersionId(String signatureValidityInMins) {
        this.versionId = versionId;
        return this;
    }

    @JsProperty(type = JsS3PresignedUrlParams.class,
            name = "urlParams",
            description = "The urlParams")
    @JsonProperty("urlParams")
    public JsS3PresignedUrlParams getUrlParams() {
        return urlParams;
    }

    public JsS3PresignedRequest withUrlParams(JsS3PresignedUrlParams urlParams) {
        this.urlParams = urlParams;
        return this;
    }
}
