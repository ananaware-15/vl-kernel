package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.api.context.transport.HttpResponse;
import com.tracelink.dnp.api.context.transport.HttpResponseEntity;

import java.util.Map;

public class HttpResponseImpl implements HttpResponse {

    private Map<String, Object> headers;
    private int statusCode;
    private String reasonPhrase;
    private HttpResponseEntityImpl httpResponseEntity;

    /**
     * Construct a HttpResponseImpl.
     */
    public HttpResponseImpl() {
    }

    /**
     * Get HTTP response headers as a map.
     *
     * @return headers
     */
    @Override
    public Map<String, Object> getHeaders() {
        return headers;
    }

    public HttpResponseImpl withHeaders(Map<String, Object> headers) {
        this.headers = headers;
        return this;
    }

    /**
     * Get HTTP response status code.
     *
     * @return status code
     */
    @Override
    public int getStatusCode() {
        return statusCode;
    }

    public HttpResponseImpl withStatusCode(int statusCode) {
        this.statusCode = statusCode;
        return this;
    }

    /**
     * Get HTTP response reason phrase.
     *
     * @return reason phrase
     */
    @Override
    public String getReasonPhrase() {
        return reasonPhrase;
    }

    public HttpResponseImpl withReasonPhrase(String reasonPhrase) {
        this.reasonPhrase = reasonPhrase;
        return this;
    }

    /**
     * Get HTTP response entity containing the response payload.
     *
     * @return entity
     */
    @Override
    public HttpResponseEntity getEntity() {
        return httpResponseEntity;
    }

    public HttpResponseImpl withEntity(HttpResponseEntityImpl entity) {
        this.httpResponseEntity = entity;
        return this;
    }
}
