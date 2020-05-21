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
import com.tracelink.dnp.sdk.handlers.messages.DnpActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpActivityProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpDeciderProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpNotificationProcessorRx;

import static java.util.Objects.isNull;

public  class MPFMessageControllerBuilder{

    private MPFMessageInternal mpfMessageInternal;
    private TLContext context;
    private MPFContext mpfContext;
    private TLObject payload;
    private TLMessageProcessor messageProcessor;

    public MPFMessageControllerBuilder(){

    }

    public MPFMessageControllerBuilder withMPFMessageInternal(MPFMessageInternal mpfMessageInternal) {
        this.mpfMessageInternal = mpfMessageInternal;
        return this;
    }

    public MPFMessageControllerBuilder withTLMessageProcessor(TLMessageProcessor messageProcessor) {
        this.messageProcessor = messageProcessor;
        return this;
    }

    public MPFMessageController build() {

        preflightCheck();
        this.messageProcessor = getMessageProcessor();
        this.context = buildContext();
        this.mpfContext = buildMpfContext();
        this.payload = decodePayload();

        MPFIntermidateMessage mpfIntermidateMessage = new MPFIntermidateMessage(mpfMessageInternal, context,
                mpfContext, payload);

        return new MPFMessageController(mpfIntermidateMessage, messageProcessor);
    }

    private TLMessageProcessor getMessageProcessor() {
        // TODO get message handler
        return messageProcessor;
    }

    private TLContext buildContext() {
        if (messageProcessor instanceof DnpDeciderProcessor
                || messageProcessor instanceof DnpActivityProcessor
                || messageProcessor instanceof DnpNotificationProcessor) {
            //TODO build dnpContext
            return null;
        } else if (messageProcessor instanceof DnpDeciderProcessorRx
                || messageProcessor instanceof DnpActivityProcessorRx
                || messageProcessor instanceof DnpNotificationProcessorRx) {
            // TODO build dnpContextRx
            return null;
        } else {
            throw new IllegalArgumentException("invalid message processor");
        }
    }

    private MPFContext buildMpfContext() {
        //TODO build mfp context
        return null;
    }

    private TLObject decodePayload() {
        // TODO decode payload
        return null;
    }

    private void preflightCheck() {
        StringBuilder missing = new StringBuilder();
        if (isNull(mpfMessageInternal)) {
            missing.append(" mpfMessageInternal");
        }
        if (missing.length() != 0) {
            String errMsg = "Missing" + missing.toString();
            throw new IllegalArgumentException(errMsg);
        }
    }
}
