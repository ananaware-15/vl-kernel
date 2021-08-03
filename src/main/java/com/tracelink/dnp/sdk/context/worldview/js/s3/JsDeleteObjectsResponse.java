package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import io.vertx.core.json.JsonObject;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;

import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.commons.collections4.ListUtils.emptyIfNull;

@JsClass(displayName = "JsDeleteObjectsResponse",
        description = " The JS equivalent of S3 DeleteObjectsResponse")
public class JsDeleteObjectsResponse {

    private List<JsDeletedObject> deleted;
    private List<JsS3Error> errors;

    /**
     * Build a new JsDeleteObjectsResponse from an AWS response.
     *
     * @param response - AWS response
     * @return new JsListObjectVersionsResponse
     */
    public static JsDeleteObjectsResponse fromAwsResponse(DeleteObjectsResponse response) {
        return new JsDeleteObjectsResponse()
                .withDeleted(emptyIfNull(response.deleted()).stream()
                        .map(JsDeletedObject::fromAwsResponse).collect(Collectors.toList()))
                .withErrors(emptyIfNull(response.errors()).stream()
                        .map(JsS3Error::fromAwsResponse).collect(Collectors.toList()));
    }

    /**
     * @param json the json to be converted to a DeleteObjectsResponse.
     * @return a DeleteObjectsResponse object.
     */
    public static DeleteObjectsResponse toDeleteObjectsResponse(JsonObject json) {
        return Optional.ofNullable(json).map(obj -> obj.mapTo(DeleteObjectsResponse.class)).orElse(null);
    }

    @JsProperty(type = JsDeletedObject.class, isArray = true, name = "deleted",
            description = "Container element for a successful delete.")
    @JsonProperty("deleted")
    public List<JsDeletedObject> getDeleted() {
        return deleted;
    }

    public JsDeleteObjectsResponse withDeleted(List<JsDeletedObject> deleted) {
        this.deleted = deleted;
        return this;
    }

    @JsProperty(type = JsS3Error.class, isArray = true, name = "errors",
            description = "Container for a failed delete actions that describes the errors it encountered.")
    @JsonProperty("errors")
    public List<JsS3Error> getErrors() {
        return errors;
    }

    public JsDeleteObjectsResponse withErrors(List<JsS3Error> errors) {
        this.errors = errors;
        return this;
    }
}
