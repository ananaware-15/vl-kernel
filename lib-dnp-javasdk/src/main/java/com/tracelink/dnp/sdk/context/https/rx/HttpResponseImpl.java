package com.tracelink.dnp.sdk.context.https.rx;

import com.tracelink.dnp.api.context.https.rx.HttpResponse;
import com.tracelink.dnp.api.context.https.rx.HttpResponseEntity;

import java.util.Map;

public class HttpResponseImpl implements HttpResponse {

    private Map<String, Object> headers;
    private int statusCode;
    private String reasonPhrase;
    private HttpResponseEntityImpl httpResponseEntity;

    public HttpResponseImpl() {
    }

    @Override
    public Map<String, Object> getHeaders() {
        return headers;
    }

    public HttpResponseImpl withHeaders(Map<String, Object> headers) {
        this.headers = headers;
        return this;
    }

    @Override
    public int getStatusCode() {
        return statusCode;
    }

    public HttpResponseImpl withStatusCode(int statusCode) {
        this.statusCode = statusCode;
        return this;
    }

    @Override
    public String getReasonPhrase() {
        return reasonPhrase;
    }

    public HttpResponseImpl withReasonPhrase(String reasonPhrase) {
        this.reasonPhrase = reasonPhrase;
        return this;
    }

    @Override
    public HttpResponseEntity getEntity() {
        return httpResponseEntity;
    }

    public HttpResponseImpl withEntity(HttpResponseEntityImpl entity) {
        this.httpResponseEntity = entity;
        return this;
    }
}
