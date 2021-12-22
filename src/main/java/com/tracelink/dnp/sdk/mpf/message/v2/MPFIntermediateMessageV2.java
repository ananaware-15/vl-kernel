/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermediateMessageBase;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;

/**
 * The intermediate class that contains required information and clients that can be used to execute message handlers
 */
public class MPFIntermediateMessageV2 implements MPFIntermediateMessageBase {
    private Message message;
    private TLObject decodedPayload;
    private HeadersInternalRequestHeaderV2 updatedHeader;

    private TLContext context;
    private MPFContextReqsCarrier contextReqs;
    private ContextLogger contextLogger;

    public Message getMessage() {
        return message;
    }

    public void setMessage(Message message) {
        this.message = message;
    }

    public TLObject getDecodedPayload() {
        return decodedPayload;
    }

    public void setDecodedPayload(TLObject decodedPayload) {
        this.decodedPayload = decodedPayload;
    }

    public MPFIntermediateMessageV2 withDecodedPayload(TLObject decodedPayload) {
        this.decodedPayload = decodedPayload;
        return this;
    }

    public HeadersInternalRequestHeaderV2 getUpdatedHeader() {
        return updatedHeader;
    }

    public void setUpdatedHeader(HeadersInternalRequestHeaderV2 updatedHeader) {
        this.updatedHeader = updatedHeader;
    }

    public MPFIntermediateMessageV2 withUpdatedHeader(HeadersInternalRequestHeaderV2 updatedHeader) {
        this.updatedHeader = updatedHeader;
        return this;
    }

    public TLContext getContext() {
        return context;
    }

    public void setContext(TLContext context) {
        this.context = context;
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

    public MPFIntermediateMessageV2 withContextLogger(ContextLogger contextLogger) {
        this.contextLogger = contextLogger;
        return this;
    }

    public MPFIntermediateMessageV2(Message message) {
        this.message = message;
    }

    /**
     * The constructor for MPFIntermediateMessage
     *
     * @param message     - messageInternal
     * @param contextReqs - contextReqs
     */
    public MPFIntermediateMessageV2(Message message,
                                    MPFContextReqsCarrier contextReqs) {
        this.message = message;
        this.contextReqs = contextReqs;
    }

    public MPFPayloadBase withOwnerId(String ownerId) {
        return message.withOwnerId(ownerId);
    }
}
