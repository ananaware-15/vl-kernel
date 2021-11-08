/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v1;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFContextInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadInterface;
import com.tracelink.dnp.utils.parser.Json;

/**
 * The class to for mpf message that will be stored in S3
 * 
 */
public class MessageInternal implements MPFPayloadInterface, TLObject {
    private MPFContextInternal mpfContextInternal;
    private MPFHeaderInternal mpfHeaderInternal;
    private DNPMessageHeaderInternal dnpMessageHeaderInternal;
    private String payload;

    public MPFContextInternal getMpfContextInternal() {
        return mpfContextInternal;
    }

    public void setMpfContextInternal(MPFContextInternal mpfContextInternal) {
        this.mpfContextInternal = mpfContextInternal;
    }

    public MPFHeaderInternal getMpfHeaderInternal() {
        return mpfHeaderInternal;
    }

    public void setMpfHeaderInternal(MPFHeaderInternal mpfHeaderInternal) {
        this.mpfHeaderInternal = mpfHeaderInternal;
    }

    public DNPMessageHeaderInternal getDnpMessageHeaderInternal() {
        return dnpMessageHeaderInternal;
    }

    public void setDnpMessageHeaderInternal(DNPMessageHeaderInternal dnpMessageHeaderInternal) {
        this.dnpMessageHeaderInternal = dnpMessageHeaderInternal;
    }

    public MessageInternal withDnpMessageHeaderInternal(DNPMessageHeaderInternal dnpMessageHeaderInternal) {
        this.dnpMessageHeaderInternal = dnpMessageHeaderInternal;
        return this;
    }

    public String getPayload() {
        return payload;
    }

    public void setPayload(String payload) {
        this.payload = payload;
    }

    @Override
    public MessageInternal withOwnerId(String ownerId) {
        dnpMessageHeaderInternal.setOwnerId(ownerId);
        return this;
    }

    /**
     * The clone method to create a new instance of MessageInternal that has the same content
     * @return  - a new instance that has the same content for this MessageInternal instance
     */
    public MessageInternal clone() {
        return Json.encode(this)
                .flatMap(jsonStr -> Json.decodeValue(jsonStr, MessageInternal.class))
                .orElseThrow(err -> new IllegalStateException("fail to clone MessageInternal", err));
    }
}


