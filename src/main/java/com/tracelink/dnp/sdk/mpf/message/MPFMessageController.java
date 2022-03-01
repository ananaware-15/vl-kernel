/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import io.reactivex.Single;

import java.util.List;

/**
 * The controller class that contains TLMessageProcessor and MPFIntermidateMessage to execute message handler
 */
public class MPFMessageController {

    private TLMessageProcessor messageProcessor;
    private MPFIntermidateMessage  inputIntermidateMessage;

    protected MPFMessageController(MPFIntermidateMessage inputIntermediateMessage,
                                   TLMessageProcessor messageProcessor) {

        this.inputIntermidateMessage = inputIntermediateMessage;
        this.messageProcessor = messageProcessor;
    }

    public TLMessageProcessor getMessageProcessor() {
        return messageProcessor;
    }

    public static MPFMessageControllerBuilder builder() {
        return new MPFMessageControllerBuilder();
    }

    public Single<List<MessageInternal>> processMessage() {
        return messageProcessor.processMessage(inputIntermidateMessage);
    }
}
