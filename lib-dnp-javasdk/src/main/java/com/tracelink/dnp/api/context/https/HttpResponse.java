package com.tracelink.dnp.api.context.https;

import java.util.Map;

public interface HttpResponse {

    /**
     * Get HTTP response headers as a map.
     *
     * @return headers
     */
    Map<String, Object> getHeaders();

    /**
     * Get HTTP response status code.
     *
     * @return status code
     */
    int getStatusCode();

    /**
     * Get HTTP response reason phrase.
     *
     * @return reason phrase
     */
    String getReasonPhrase();

    /**
     * Get HTTP response entity containing the response payload.
     *
     * @return entity
     */
    HttpResponseEntity getEntity();
}
