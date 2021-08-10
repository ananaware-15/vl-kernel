package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToGetRequest;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import io.vertx.core.json.JsonObject;

import java.util.Optional;

@JsClass(displayName = "JsS3PresignedToGetRequest",
        description = " TThe JS equivalent of S3PresignedToGetRequest")
public class JsS3PresignedToGetRequest extends JsS3PresignedRequest {

    /**
     * An optional custom file name to be set when the object gets downloaded using the presigned url
     */
    private String customFilenameForDownload;

    /**
     * @param json the json to be converted.
     * @return a S3PresignedToGetRequest object.
     */
    public static S3PresignedToGetRequest toS3PresignedToGetRequest(JsonObject json) {
        return Optional.ofNullable(json).map(obj -> obj.mapTo(S3PresignedToGetRequest.class)).orElse(null);
    }

    @JsProperty(type = String.class,
            name = "customFilenameForDownload",
            description = "The customFilenameForDownload")
    @JsonProperty("customFilenameForDownload")
    public String getCustomFilenameForDownload() {
        return customFilenameForDownload;
    }

    public JsS3PresignedToGetRequest withCustomFilenameForDownload(String customFilenameForDownload) {
        this.customFilenameForDownload = customFilenameForDownload;
        return this;
    }
}
