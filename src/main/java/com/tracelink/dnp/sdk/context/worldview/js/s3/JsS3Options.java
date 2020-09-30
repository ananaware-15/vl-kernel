package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import com.tracelink.dnp.sdk.handlers.events.js.JsTLObject;
import com.tracelink.dnp.utils.parser.Json;
import io.vertx.core.json.JsonObject;

import java.util.Map;

public class JsS3Options {
    private Map<String, String> metadataForUnmodeledObject;
    private int maxKeysToList;

    public static S3Options toS3Options(JsonObject json) {
        if (json == null) {
            return null;
        }
        return Json.decodeValue(json.encode(), S3Options.class).get();
    }

    @JsProperty(type = JsTLObject.class,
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

    @JsProperty(type = int.class,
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
}
