package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import io.vertx.core.json.JsonObject;

import java.util.Map;
import java.util.Optional;

@JsClass(displayName = "S3Options", description = "S3 options")
public class JsS3Options {
    private Map<String, String> metadataForUnmodeledObject;
    private int maxKeysToList;
    private String customFilenameForDownload;

    /**
     * @param json the jason  to be converted.
     * @return a S3Options object.
     */
    public static S3Options toS3Options(JsonObject json) {
        return Optional.ofNullable(json).map(obj -> obj.mapTo(S3Options.class)).orElse(null);
    }

    @JsProperty(type = GenericTLObject.class,
            name = "metadataForUnmodeledObject",
            description = "The metadataForUnmodeledObject.")
    @JsonProperty("metadataForUnmodeledObject")
    public Map<String, String> getMetadataForUnmodeledObject() {
        return metadataForUnmodeledObject;
    }

    public JsS3Options withMetadataForUnmodeledObject(Map<String, String> metadataForUnmodeledObject) {
        this.metadataForUnmodeledObject = metadataForUnmodeledObject;
        return this;
    }

    @JsProperty(type = Integer.class,
            name = "maxKeysToList",
            description = "The maxKeysToList.")
    @JsonProperty("maxKeysToList")
    public int getMaxKeysToList() {
        return maxKeysToList;
    }

    public JsS3Options withMaxKeysToList(int maxKeysToList) {
        this.maxKeysToList = maxKeysToList;
        return this;
    }

    @JsProperty(type = String.class,
            name = "customFilenameForDownload",
            description = "Custom filename to be set for the file when downloaded using presigned url.")
    @JsonProperty("customFilenameForDownload")
    public String getCustomFilenameForDownload() {
        return customFilenameForDownload;
    }

    public JsS3Options withCustomFilenameForDownload(String customFilenameForDownload) {
        this.customFilenameForDownload = customFilenameForDownload;
        return this;
    }
}
