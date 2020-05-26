/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.sdk.config.TLMPFConfigRetriever;
import com.tracelink.dnp.sdk.config.TLMPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.handlers.messages.DnpActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpActivityProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpDeciderProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpNotificationProcessorRx;
import io.reactivex.Completable;
import io.reactivex.Single;

import java.util.List;

import static java.util.Objects.isNull;

public class MPFMessageController {

    private TLMessageProcessor messageProcessor;
    private MPFIntermidateMessage  inputIntermidateMessage;

    protected MPFMessageController(MPFIntermidateMessage inputIntermediateMessage, TLMessageProcessor messageProcessor) {

        this.inputIntermidateMessage = inputIntermediateMessage;
        this.messageProcessor = messageProcessor;
    }

    public TLMessageProcessor getMessageProcessor() {
        return messageProcessor;
    }

    public static MPFMessageControllerBuilder builder() {
        return new MPFMessageControllerBuilder();
    }

    public Single<List<MPFMessageInternal>> processMessage() {
        return messageProcessor.processMessage(inputIntermidateMessage);
    }
}
