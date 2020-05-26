/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;

/**
 * The class to for mpf message that will be saved in S3
 * 
 * @author: Andy Nie
 */
public class MPFMessageInternal {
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

    public String getPayload() {
        return payload;
    }

    public void setPayload(String payload) {
        this.payload = payload;
    }

    public MPFMessageInternal clone() {
        return Json.encode(this)
                .flatMap(jsonStr -> Json.decodeValue(jsonStr, MPFMessageInternal.class))
                .orElseThrow(err -> new IllegalStateException("fail to clone MPFMessageInternal", err));
    }
}


