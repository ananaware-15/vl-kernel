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
import com.tracelink.dnp.sdk.handlers.messages.DnpActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpActivityProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpDeciderProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpNotificationProcessorRx;
import io.reactivex.Completable;
import io.reactivex.Single;

import static java.util.Objects.isNull;

public class MPFMessageController {

    private TLMessageProcessor messageProcessor;
    private MPFIntermidateMessage  inputIntermidateMessage;
    private MPFIntermidateMessage  outputIntermidateMessage;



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

    public Completable processMessage() {
        return messageProcessor.processMessage(inputIntermidateMessage)
                .doOnSuccess(output -> this.outputIntermidateMessage = output)
                .ignoreElement()
                .andThen(Completable.defer(this::handleOutputIntermidateMessage));


    }

    private Completable handleOutputIntermidateMessage() {
        // TODO publish message back to kafka or dead letter queue
        return Completable.complete();
    }
}
