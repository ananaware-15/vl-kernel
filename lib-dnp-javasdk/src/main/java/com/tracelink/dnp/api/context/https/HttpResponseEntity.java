package com.tracelink.dnp.api.context.https;

import com.tracelink.dnp.utils.parser.JsonObject;

public interface HttpResponseEntity {

    /**
     * Get length of HTTP response entity.
     *
     * @return content length
     */
    int getContentLength();

    /**
     * Get type of HTTP response content, ex. application/json, multipart/form-data, etc.
     *
     * @return content type
     */
    String getContentType();

    /**
     * Get HTTP response content as a JSON object.
     *
     * @return response JSON content
     */
    JsonObject getJsonContent();

    /**
     * Get HTTP response content as a raw string.
     *
     * @return response content
     */
    String getRawContent();
}
