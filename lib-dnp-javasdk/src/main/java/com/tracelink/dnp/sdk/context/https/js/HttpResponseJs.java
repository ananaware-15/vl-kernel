package com.tracelink.dnp.sdk.context.https.js;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.context.https.HttpResponse;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.HashMap;
import java.util.Map;

@JsClass(displayName = "HttpResponse")
public class HttpResponseJs {

    private Map<String, Object> headers;
    private int statusCode;
    private String reasonPhrase;
    private HttpResponseEntityJs httpResponseEntity;

    /**
     * Create a HttpResponseJs using information from a Java HttpResponse.
     *
     * @param javaResponse - Java HTTP Response
     * @return JS HttpResponse
     */
    public static HttpResponseJs fromJavaHttpResponse(HttpResponse javaResponse) {
        return new HttpResponseJs()
                .withHeaders(javaResponse.getHeaders())
                .withStatusCode(javaResponse.getStatusCode())
                .withReasonPhrase(javaResponse.getReasonPhrase())
                .withEntity(HttpResponseEntityJs.fromJavaHttpResponseEntity(javaResponse.getEntity()));
    }

    /**
     * Get HTTP response headers as a map.
     *
     * @return headers
     */
    @HostAccess.Export
    @JsProperty(type = GenericTLObject.class, name = "headers", description = "Gets the headers")
    @JsonProperty("headers")
    public Map<String, Object> getHeaders() {
        return headers;
//        JsWrapper jsWrapper = new JsWrapper();
//        return jsWrapper.wrapForJavaScript(headers.getMap(), false);
    }

    public HttpResponseJs withHeaders(Map<String, Object> headers) {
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
    @JsonProperty("entity")
    public HttpResponseEntityJs getEntity() {
        return httpResponseEntity;
    }

    public HttpResponseJs withEntity(HttpResponseEntityJs entity) {
        this.httpResponseEntity = entity;
        return this;
    }
}