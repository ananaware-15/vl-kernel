package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.google.common.collect.Maps;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.JsonObject;
import software.amazon.awssdk.core.BytesWrapper;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import java.util.Map;
import java.util.function.Function;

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
                .withContent(getContentObj(getObjectResponseBytes))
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

    private static Map<String, Object> getContentObj(ResponseBytes<GetObjectResponse> getObjectResponseBytes) {
        return Try.ofNullable(getObjectResponseBytes)
                .map(BytesWrapper::asUtf8String)
                .map((Function<String, JsonObject>) JsonObject::new)
                .map(JsonObject::getMap)
                .getOrElseGet(ex -> Maps.newHashMap());
    }
}
