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

@JsClass(displayName = "S3DeleteObjectsResponse",
        description = "")
public class JsDeleteObjectsResponseV1 {

    private List<String> deleted;

    /**
     * Build a new JsDeleteObjectsResponse from an AWS response.
     *
     * @param deletedList - deleted s3 objects
     * @return new JsListObjectVersionsResponse
     */
    public static JsDeleteObjectsResponseV1 fromAwsResponse(List<String> deletedList) {
        return new JsDeleteObjectsResponseV1()
                .withDeleted(emptyIfNull(deletedList));
    }

    @JsProperty(type = String.class, isArray = true, name = "deleted",
            description = "deleted s3 objects")
    @JsonProperty("deleted")
    public List<String> getDeleted() {
        return deleted;
    }

    public JsDeleteObjectsResponseV1 withDeleted(List<String> deleted) {
        this.deleted = deleted;
        return this;
    }
}
