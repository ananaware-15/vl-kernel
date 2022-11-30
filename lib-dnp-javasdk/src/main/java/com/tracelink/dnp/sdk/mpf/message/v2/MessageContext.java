/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2;

import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import org.apache.commons.lang3.StringUtils;

/**
 * Message context to store headers for S3/kafka.
 * Created by alyman on 18Nov2021
 */
public class MessageContext {
    private HeadersInternalRequestHeaderV2 headers;
    private String publishingOwnerId;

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

    /**
     * Gets publishing owner id
     *
     * @return the publishing owner id
     */
    public String getPublishingOwnerId() {
        return publishingOwnerId;
    }

    /**
     * Gets publishing owner id, defaults to given value if blank
     *
     * @param defaultOwnerId Owner id to use if publishingOwnerId is blank
     * @return the publishing owner id
     */
    public String getPublishingOwnerId(String defaultOwnerId) {
        return StringUtils.isBlank(publishingOwnerId) ? defaultOwnerId : publishingOwnerId;
    }

    /**
     * Sets publishing owner id
     *
     * @param publishingOwnerId the publishing owner id
     */
    public void setPublishingOwnerId(String publishingOwnerId) {
        this.publishingOwnerId = publishingOwnerId;
    }

    /**
     * With publishing owner id.
     *
     * @param publishingOwnerId the publishing owner id
     * @return the message
     */
    public MessageContext withPublishingOwnerId(String publishingOwnerId) {
        this.publishingOwnerId = publishingOwnerId;
        return this;
    }
}
