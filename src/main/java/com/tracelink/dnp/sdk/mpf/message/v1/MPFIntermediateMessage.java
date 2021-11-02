/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v1;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadInterface;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;

import io.reactivex.Maybe;

/**
 * The intermediate class that contains required information and clients that can be used to execute message handlers
 */
public class MPFIntermediateMessage implements MPFPayloadInterface {
    private MessageInternal messageInternal;
    private Maybe<TLContext> context;
    private MPFContext mpfContext;
    private TLObject payload;


    public MessageInternal getMessageInternal() {
        return messageInternal;
    }

    public void setMessageInternal(MessageInternal messageInternal) {
        this.messageInternal = messageInternal;
    }

    public Maybe<TLContext> getContext() {
        return context;
    }

    public void setContext(Maybe<TLContext> context) {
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

    public MPFIntermediateMessage(MessageInternal messageInternal) {
        this.messageInternal = messageInternal;
    }

    /**
     * The constructor for MPFIntermidateMessage
     * @param messageInternal       - messageInternal
     * @param context               - Maybe of DnpContext or DnpContextRx
     * @param mpfContext            - An instance of MPFContext implementation
     */
    public MPFIntermediateMessage(MessageInternal messageInternal, Maybe<TLContext> context,
                                  MPFContext mpfContext) {

        this.messageInternal = messageInternal;
        this.context = context;
        this.mpfContext = mpfContext;
    }

    @Override
    public MPFPayloadInterface withOwnerId(String ownerId) {
        return messageInternal.withOwnerId(ownerId);
    }
}
