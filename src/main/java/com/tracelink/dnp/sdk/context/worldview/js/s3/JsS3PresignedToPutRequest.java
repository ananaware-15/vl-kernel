package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToPutRequest;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import io.vertx.core.json.JsonObject;

import java.util.Optional;

@JsClass(displayName = "JsS3PresignedToPutRequest",
        description = " The JS equivalent of S3PresignedToPutRequest")
public class JsS3PresignedToPutRequest extends JsS3PresignedRequest {

    /**
     * @param json the json to be converted.
     * @return a S3PresignedToGetRequest object.
     */
    public static S3PresignedToPutRequest toS3PresignedToPutRequest(JsonObject json) {
        return Optional.ofNullable(json).map(obj -> obj.mapTo(S3PresignedToPutRequest.class)).orElse(null);
    }

}
