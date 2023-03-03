package com.tracelink.dnp.sdk.context.https.js;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.context.https.HttpResponseEntity;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Map;

@JsClass(displayName = "HttpResponseEntity")
public class HttpResponseEntityJs {

    private int contentLength;
    private String contentType;
    private JsonObject jsonContent;
    private String rawContent;

    /**
     * Create a HttpResponseEntityJs using information from a Java HttpResponseEntity.
     *
     * @param javaEntity - Java HTTP Response Entity
     * @return JS HttpResponseEntity
     */
    public static HttpResponseEntityJs fromJavaHttpResponseEntity(HttpResponseEntity javaEntity) {
        com.tracelink.dnp.utils.parser.JsonObject javaJsonContent = javaEntity.getJsonContent();
        JsonObject jsJsonContent;
        if (javaJsonContent == null) {
            jsJsonContent = null;
        } else {
            jsJsonContent = new JsonObject(javaJsonContent.getMap());
        }
        return new HttpResponseEntityJs()
                .withContentLength(javaEntity.getContentLength())
                .withContentType(javaEntity.getContentType())
                .withRawContent(javaEntity.getRawContent())
                .withJsonContent(jsJsonContent);
    }

    /**
     * Get length of HTTP response entity.
     *
     * @return content length
     */
    @HostAccess.Export
    @JsProperty(type = String.class, name = "contentLength", description = "Gets the content length")
    @JsonProperty("contentLength")
    public int getContentLength() {
        return contentLength;
    }

    public HttpResponseEntityJs withContentLength(int contentLength) {
        this.contentLength = contentLength;
        return this;
    }

    /**
     * Get type of HTTP response content, ex. application/json, multipart/form-data, etc.
     *
     * @return content type
     */
    @HostAccess.Export
    @JsonProperty("contentType")
    @JsProperty(type = String.class, name = "contentType", description = "Gets the content type")
    public String getContentType() {
        return contentType;
    }

    public HttpResponseEntityJs withContentType(String contentType) {
        this.contentType = contentType;
        return this;
    }

    /**
     * Get HTTP response content as a JSON object.
     *
     * @return response JSON content
     */
    @HostAccess.Export
    @JsProperty(type = GenericTLObject.class, name = "jsonContent", description = "Gets the JSON content")
    public Map<String, Object> getJsonContent() {
        if (jsonContent == null) {
            return null;
        } else {
            return jsonContent.getMap();
        }
    }

    public HttpResponseEntityJs withJsonContent(JsonObject jsonContent) {
        this.jsonContent = jsonContent;
        return this;
    }

    /**
     * Get HTTP response content as a raw string.
     *
     * @return response content
     */
    @HostAccess.Export
    @JsProperty(type = String.class, name = "rawContent", description = "Gets the raw content")
    @JsonProperty("rawContent")
    public String getRawContent() {
        return rawContent;
    }

    public HttpResponseEntityJs withRawContent(String rawContent) {
        this.rawContent = rawContent;
        return this;
    }
}