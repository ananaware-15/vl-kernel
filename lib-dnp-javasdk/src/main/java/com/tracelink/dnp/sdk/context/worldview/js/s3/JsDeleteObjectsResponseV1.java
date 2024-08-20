package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import java.util.List;

import static org.apache.commons.collections4.ListUtils.emptyIfNull;

@JsClass(displayName = "S3DeleteObjectsResponseV1",
        description = "")
public class JsDeleteObjectsResponseV1 {

    private List<String> deleted;

    /**
     * Build a new JsDeleteObjectsResponseV1 from an AWS response.
     *
     * @param deletedList - deleted s3 objects
     * @return new JsDeleteObjectsResponseV1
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
