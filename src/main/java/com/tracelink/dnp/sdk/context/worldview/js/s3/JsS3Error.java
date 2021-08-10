package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import io.vertx.core.json.JsonObject;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;
import software.amazon.awssdk.services.s3.model.DeletedObject;
import software.amazon.awssdk.services.s3.model.S3Error;

import java.util.Optional;

@JsClass(displayName = "JsS3Error",
        description = " The JS equivalent of S3Error")
public class JsS3Error {
    private String key;
    private String versionId;
    private String message;
    private String code;

    /**
     * Build a new JsDeletedObject from an AWS response.
     *
     * @param response - AWS response
     * @return new JsDeletedObject
     */
    public static JsS3Error fromAwsResponse(S3Error response) {
        return new JsS3Error()
                .withKey(response.key())
                .withVersionId(response.versionId())
                .withMessage(response.message())
                .withCode(response.code());
    }

    /**
     * @param json the json to be converted to a S3Error.
     * @return a S3Error object.
     */
    public static S3Error toS3Error(JsonObject json) {
        return Optional.ofNullable(json).map(obj -> obj.mapTo(S3Error.class)).orElse(null);
    }

    @JsProperty(type = String.class, name = "key", description = "keyRelative of the deleted object.")
    @JsonProperty("key")
    public String getKey() {
        return key;
    }

    public JsS3Error withKey(String key) {
        this.key = key;
        return this;
    }

    @JsProperty(type = String.class, name = "versionId", description = "The version ID of the deleted object.")
    @JsonProperty("versionId")
    public String getVersionId() {
        return versionId;
    }

    public JsS3Error withVersionId(String versionId) {
        this.versionId = versionId;
        return this;
    }

    @JsProperty(type = String.class, name = "message", description = "Error message")
    @JsonProperty("message")
    public String getMessage() {
        return message;
    }

    public JsS3Error withMessage(String message) {
        this.message = message;
        return this;
    }

    @JsProperty(type = String.class, name = "code", description = "Error code")
    @JsonProperty("code")
    public String getCode() {
        return code;
    }

    public JsS3Error withCode(String code) {
        this.code = code;
        return this;
    }
}
