package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.api.context.transport.HttpResponseEntity;
import com.tracelink.dnp.utils.parser.JsonObject;

public class HttpResponseEntityImpl implements HttpResponseEntity {

    private int contentLength;
    private String contentType;
    private JsonObject jsonContent;
    private String rawContent;

    /**
     * Construct a HttpResponseEntityImpl.
     */
    public HttpResponseEntityImpl() {
    }

    /**
     * Get length of HTTP response entity.
     *
     * @return content length
     */
    @Override
    public int getContentLength() {
        return contentLength;
    }

    public HttpResponseEntityImpl withContentLength(int contentLength) {
        this.contentLength = contentLength;
        return this;
    }

    /**
     * Get type of HTTP response content, ex. application/json, multipart/form-data, etc.
     *
     * @return content type
     */
    @Override
    public String getContentType() {
        return contentType;
    }

    public HttpResponseEntityImpl withContentType(String contentType) {
        this.contentType = contentType;
        return this;
    }

    /**
     * Get HTTP response content as a JSON object.
     *
     * @return response JSON content
     */
    @Override
    public JsonObject getJsonContent() {
        return jsonContent;
    }

    public HttpResponseEntityImpl withJsonContent(JsonObject jsonContent) {
        this.jsonContent = jsonContent;
        return this;
    }

    /**
     * Get HTTP response content as a raw string.
     *
     * @return response content
     */
    @Override
    public String getRawContent() {
        return rawContent;
    }

    public HttpResponseEntityImpl withRawContent(String rawContent) {
        this.rawContent = rawContent;
        return this;
    }
}
