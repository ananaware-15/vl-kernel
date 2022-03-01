/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2;

import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;

/**
 * Message context to store headers for S3/kafka.
 * Created by alyman on 18Nov2021
 */
public class MessageContext {
    private HeadersInternalRequestHeaderV2 headers;

    /**
     * Gets headers.
     *
     * @return the headers
     */
    public HeadersInternalRequestHeaderV2 getHeaders() {
        return headers;
    }

    /**
     * Sets headers.
     *
     * @param headers the headers
     */
    public void setHeaders(HeadersInternalRequestHeaderV2 headers) {
        this.headers = headers;
    }

    /**
     * With headers message context.
     *
     * @param headers the headers
     * @return the message context
     */
    public MessageContext withHeaders(HeadersInternalRequestHeaderV2 headers) {
        this.headers = headers;
        return this;
    }
}
