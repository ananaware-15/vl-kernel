package com.tracelink.dnp.sdk.context.https.js;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "HttpResponse")
public class HttpResponseJs {

    private JsonObject headers;
    private int statusCode;
    private String reasonPhrase;
    private HttpResponseEntityJs httpResponseEntity;

    /**
     * Construct a HttpResponseJs.
     */
    public HttpResponseJs() {
    }

    /**
     * Get HTTP response headers as a map.
     *
     * @return headers
     */
    @HostAccess.Export
    @JsProperty(type = JsonObject.class, name = "headers", description = "Gets the headers")
    @JsonProperty("headers")
    public JsonObject getHeaders() {
        return headers;
    }

    public HttpResponseJs withHeaders(JsonObject headers) {
        this.headers = headers;
        return this;
    }

    /**
     * Get HTTP response status code.
     *
     * @return status code
     */
    @HostAccess.Export
    @JsProperty(type = String.class, name = "statusCode", description = "Gets the status code")
    @JsonProperty("statusCode")
    public int getStatusCode() {
        return statusCode;
    }

    public HttpResponseJs withStatusCode(int statusCode) {
        this.statusCode = statusCode;
        return this;
    }

    /**
     * Get HTTP response reason phrase.
     *
     * @return reason phrase
     */
    @HostAccess.Export
    @JsProperty(type = String.class, name = "reasonPhrase", description = "Gets the reason phrase")
    @JsonProperty("reasonPhrase")
    public String getReasonPhrase() {
        return reasonPhrase;
    }

    public HttpResponseJs withReasonPhrase(String reasonPhrase) {
        this.reasonPhrase = reasonPhrase;
        return this;
    }

    /**
     * Get HTTP response entity containing the response payload.
     *
     * @return entity
     */
    @HostAccess.Export
    @JsProperty(type = HttpResponseEntityJs.class, name = "contentLength", description = "Gets the content length")
    @JsonProperty("contentLength")
    public HttpResponseEntityJs getEntity() {
        return httpResponseEntity;
    }

    public HttpResponseJs withEntity(HttpResponseEntityJs entity) {
        this.httpResponseEntity = entity;
        return this;
    }
}
