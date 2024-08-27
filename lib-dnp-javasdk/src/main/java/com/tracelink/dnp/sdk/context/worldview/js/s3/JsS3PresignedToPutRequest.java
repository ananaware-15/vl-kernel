package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToPutRequest;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;

import java.util.Optional;

@JsClass(displayName = "S3PresignedToPutRequest", description = "")
public class JsS3PresignedToPutRequest extends JsS3PresignedRequest {

    /**
     * @param json the json to be converted.
     * @return a S3PresignedToGetRequest object.
     */
    public static S3PresignedToPutRequest toS3PresignedToPutRequest(TLJsonObject json) {
        return Optional.ofNullable(json)
                .map(obj -> obj.mapTo(S3PresignedToPutRequest.class).getOrElseGet(ex -> null))
                .orElse(null);
    }

}
