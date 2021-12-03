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
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import io.reactivex.Maybe;

/**
 * The Intermidate class that contains required information and clients that can be used to execute message handlers
 */
public class MPFIntermidateMessage {
    private MessageInternal messageInternal;
    private TLContext context;
    private MPFContext mpfContext;
    private TLObject payload;
    private MPFContextReqsCarrier contextReqs;
    private ContextLogger contextLogger;
    private HeadersInternalRequestHeaderV2 header;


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

    public MPFContextReqsCarrier getContextReqs() {
        return contextReqs;
    }

    public void setContextReqs(MPFContextReqsCarrier contextReqs) {
        this.contextReqs = contextReqs;
    }

    public ContextLogger getContextLogger() {
        return contextLogger;
    }

    public void setContextLogger(ContextLogger contextLogger) {
        this.contextLogger = contextLogger;
    }

    public HeadersInternalRequestHeaderV2 getHeader() {
        return header;
    }

    public void setHeader(HeadersInternalRequestHeaderV2 header) {
        this.header = header;
    }

    public MPFIntermidateMessage(MessageInternal messageInternal) {
        this.messageInternal = messageInternal;
    }

    /**
     * The constructor for MPFIntermidateMessage
     * @param messageInternal       - messageInternal
     * @param context               - Maybe of DnpContext or DnpContextRx
     * @param mpfContext            - An instance of MPFContext implementation
     */
    public MPFIntermidateMessage(MessageInternal messageInternal, TLContext context,
                                 MPFContext mpfContext) {

        this.messageInternal = messageInternal;
        this.context = context;
        this.mpfContext = mpfContext;
    }

    /**
     * The constructor for MPFIntermidateMessage
     *
     * @param messageInternal - messageInternal
     * @param mpfContext      - An instance of MPFContext implementation
     * @param contextReqs     - contextReqs
     */
    public MPFIntermidateMessage(MessageInternal messageInternal,
                                 MPFContext mpfContext,
                                 MPFContextReqsCarrier contextReqs) {

        this.messageInternal = messageInternal;
        this.mpfContext = mpfContext;
        this.contextReqs = contextReqs;
    }


}
