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

    public TLContext getContext() {
        return context;
    }

    public MPFContext getMpfContext() {
        return mpfContext;
    }

    public TLObject getPayload() {
        return payload;
    }

    public MPFIntermidateMessage(MPFMessageInternal mpfMessageInternal, TLContext context,
                                 MPFContext mpfContext, TLObject payload) {

        this.mpfMessageInternal = mpfMessageInternal;
        this.context = context;
        this.mpfContext = mpfContext;
        this.payload = payload;
    }
}
