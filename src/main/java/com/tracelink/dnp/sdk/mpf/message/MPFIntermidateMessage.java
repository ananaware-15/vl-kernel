/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.messages.MPFContext;

public class MPFIntermidateMessage {
    private MPFMessageInternal mpfMessageInternal;
    private TLContext context;
    private MPFContext mpfContext;
    private TLObject payload;


    public MPFMessageInternal getMpfMessageInternal() {
        return mpfMessageInternal;
    }

    public void setMpfMessageInternal(MPFMessageInternal mpfMessageInternal) {
        this.mpfMessageInternal = mpfMessageInternal;
    }

    public TLContext getContext() {
        return context;
    }

    public void setContext(TLContext context) {
        this.context = context;
    }

    public MPFContext getMpfContext() {
        return mpfContext;
    }

    public void setMpfContext(MPFContext mpfContext) {
        this.mpfContext = mpfContext;
    }

    public TLObject getPayload() {
        return payload;
    }

    public void setPayload(TLObject payload) {
        this.payload = payload;
    }

    public MPFIntermidateMessage(MPFMessageInternal mpfMessageInternal) {
        this.mpfMessageInternal = mpfMessageInternal;
    }

    public MPFIntermidateMessage(MPFMessageInternal mpfMessageInternal, TLContext context,
                                 MPFContext mpfContext, TLObject payload) {

        this.mpfMessageInternal = mpfMessageInternal;
        this.context = context;
        this.mpfContext = mpfContext;
        this.payload = payload;
    }
}
