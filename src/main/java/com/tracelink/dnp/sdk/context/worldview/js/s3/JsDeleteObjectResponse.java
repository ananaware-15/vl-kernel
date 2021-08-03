package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import io.vertx.core.json.JsonObject;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;

import java.util.Optional;

@JsClass(displayName = "JsDeleteObjectResponse",
        description = " The JS equivalent of S3 DeleteObjectResponse")
public class JsDeleteObjectResponse {

    private String versionId;
    private Boolean deleteMarker;

    /**
     * Build a new JsDeleteObjectResponse from an AWS response.
     *
     * @param response - AWS response
     * @return new JsDeleteObjectResponse
     */
    public static JsDeleteObjectResponse fromAwsResponse(DeleteObjectResponse response) {
        return new JsDeleteObjectResponse()
                .withVersionId(response.versionId())
                .withDeleteMarker(response.deleteMarker());
    }

    /**
     * @param json the json to be converted a DeleteObjectResponse.
     * @return a DeleteObjectResponse object.
     */
    public static DeleteObjectResponse toDeleteObjectResponse(JsonObject json) {
        return Optional.ofNullable(json).map(obj -> obj.mapTo(DeleteObjectResponse.class)).orElse(null);
    }

    @JsProperty(type = String.class,
            name = "versionId",
            description = "The version ID of the deleted object.")
    @JsonProperty("versionId")
    public String getVersionId() {
        return versionId;
    }

    public JsDeleteObjectResponse withVersionId(String versionId) {
        this.versionId = versionId;
        return this;
    }

    @JsProperty(type = Boolean.class,
            name = "deleteMarker",
            description = "Specifies whether the versioned object that was deleted was a delete marker.")
    @JsonProperty("deleteMarker")
    public Boolean getDeleteMarker() {
        return deleteMarker;
    }

    public JsDeleteObjectResponse withDeleteMarker(Boolean deleteMarker) {
        this.deleteMarker = deleteMarker;
        return this;
    }
}
