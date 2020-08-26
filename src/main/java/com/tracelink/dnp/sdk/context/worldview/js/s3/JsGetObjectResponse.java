package com.tracelink.dnp.sdk.context.worldview.js.s3;

import io.vertx.core.json.JsonObject;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import java.util.Map;

@SuppressWarnings("unused")
public class JsGetObjectResponse {
    private Map<String, Object> content;
    private JsGetObjectResponseMetadata metadata;

    /**
     * Build a new JsGetObjectResponse from an AWS response.
     *
     * @param getObjectResponseBytes - AWS response
     * @return new JsGetObjectResponseMetadata
     */
    public static JsGetObjectResponse fromAwsResponse(ResponseBytes<GetObjectResponse> getObjectResponseBytes) {
        return new JsGetObjectResponse()
                .withContent(new JsonObject(getObjectResponseBytes.asUtf8String()).getMap())
                .withMetadata(JsGetObjectResponseMetadata.fromAwsResponse(getObjectResponseBytes.response()));
    }

    public Map<String, Object> getContent() {
        return content;
    }

    public void setContent(Map<String, Object> content) {
        this.content = content;
    }

    public JsGetObjectResponse withContent(Map<String, Object> content) {
        this.content = content;
        return this;
    }

    public JsGetObjectResponseMetadata getMetadata() {
        return metadata;
    }

    public void setMetadata(JsGetObjectResponseMetadata metadata) {
        this.metadata = metadata;
    }

    public JsGetObjectResponse withMetadata(JsGetObjectResponseMetadata metadata) {
        this.metadata = metadata;
        return this;
    }
}
