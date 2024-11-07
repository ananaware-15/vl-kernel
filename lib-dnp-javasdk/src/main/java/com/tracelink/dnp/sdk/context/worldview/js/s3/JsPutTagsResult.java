package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.context.worldview.s3.result.PutTagsResult;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import io.vertx.core.json.JsonObject;

import java.util.Optional;

@JsClass(displayName = "PutTagsResult",
        description = "")
public class JsPutTagsResult extends JsGenericResult {

    private String versionId;

    /**
     * Build a new JsPutTagsResult from an PutTagsResult.
     *
     * @param result - PutTagsResult
     * @return new JsPutTagsResult
     */
    public static JsPutTagsResult fromPutTagsResult(PutTagsResult result) {
        return new JsPutTagsResult().withVersionId(result
                .getPutObjectTaggingResponse()
                .versionId());
    }

    /**
     * @param json the json to be converted a PutTagsResult.
     * @return a PutTagsResult object.
     */
    public static PutTagsResult toPutTagsResult(JsonObject json) {
        return Optional.ofNullable(json).map(obj -> obj.mapTo(PutTagsResult.class)).orElse(null);
    }

    @JsProperty(type = String.class,
            name = "versionId",
            description = "The version ID of the object on which tags are set")
    @JsonProperty("versionId")
    public String getVersionId() {
        return versionId;
    }

    public JsPutTagsResult withVersionId(String versionId) {
        this.versionId = versionId;
        return this;
    }
}
