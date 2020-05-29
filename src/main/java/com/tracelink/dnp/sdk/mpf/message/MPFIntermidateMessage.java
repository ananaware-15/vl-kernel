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

/**
 * The Intermidate class that contains required information and clients that can be used to execute message handlers
 */
public class MPFIntermidateMessage {
    private MessageInternal messageInternal;
    private TLContext context;
    private MPFContext mpfContext;
    private TLObject payload;


    public MessageInternal getMessageInternal() {
        return messageInternal;
    }

    public void setMessageInternal(MessageInternal messageInternal) {
        this.messageInternal = messageInternal;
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

    public MPFIntermidateMessage(MessageInternal messageInternal) {
        this.messageInternal = messageInternal;
    }

    /**
     * The constructor for MPFIntermidateMessage
     * @param messageInternal       - messageInternal
     * @param context               - DnpContext or DnpContextRx
     * @param mpfContext            - An instance of MPFContext implementation
     * @param payload               - payload
     */
    public MPFIntermidateMessage(MessageInternal messageInternal, TLContext context,
                                 MPFContext mpfContext, TLObject payload) {

        this.messageInternal = messageInternal;
        this.context = context;
        this.mpfContext = mpfContext;
        this.payload = payload;
    }
}
