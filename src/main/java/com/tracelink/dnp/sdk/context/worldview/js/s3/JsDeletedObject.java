package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import io.vertx.core.json.JsonObject;
import software.amazon.awssdk.services.s3.model.DeletedObject;

import java.util.Optional;

@JsClass(displayName = "JsDeletedObject",
        description = " The JS equivalent of S3 DeletedObject")
public class JsDeletedObject {
    private String key;
    private String versionId;
    private Boolean deleteMarker;
    private String deleteMarkerVersionId;

    /**
     * Build a new DeleteObjectResponse from an AWS response.
     *
     * @param response - AWS response
     * @return new DeleteObjectResponse
     */
    public static JsDeletedObject fromAwsResponse(DeletedObject response) {
        return new JsDeletedObject()
                .withKey(response.key())
                .withVersionId(response.versionId())
                .withDeleteMarker(response.deleteMarker())
                .withDeleteMarkerVersionId(response.deleteMarkerVersionId());
    }

    /**
     * @param json the json to be converted to a DeletedObject.
     * @return a DeletedObject object.
     */
    public static DeletedObject toDeletedObject(JsonObject json) {
        return Optional.ofNullable(json).map(obj -> obj.mapTo(DeletedObject.class)).orElse(null);
    }

    @JsProperty(type = String.class,
            name = "key",
            description = "keyRelative of the deleted object.")
    @JsonProperty("key")
    public String getKey() {
        return key;
    }

    public JsDeletedObject withKey(String key) {
        this.key = key;
        return this;
    }

    @JsProperty(type = String.class,
            name = "versionId",
            description = "The version ID of the deleted object.")
    @JsonProperty("versionId")
    public String getVersionId() {
        return versionId;
    }

    public JsDeletedObject withVersionId(String versionId) {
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

    public JsDeletedObject withDeleteMarker(Boolean deleteMarker) {
        this.deleteMarker = deleteMarker;
        return this;
    }

    @JsProperty(type = String.class,
            name = "deleteMarkerVersionId",
            description = "The version ID of the delete marker created as a result of the DELETE operation.")
    @JsonProperty("deleteMarkerVersionId")
    public String getDeleteMarkerVersionId() {
        return deleteMarkerVersionId;
    }

    public JsDeletedObject withDeleteMarkerVersionId(String deleteMarkerVersionId) {
        this.deleteMarkerVersionId = deleteMarkerVersionId;
        return this;
    }
}
