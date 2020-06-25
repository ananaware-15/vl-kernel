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
import com.tracelink.dnp.sdk.context.ModuleClassLoader;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.DnpActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpActivityProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpDeciderProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpNotificationProcessorRx;
import com.tracelink.dnp.sdk.utils.PojoSchemaUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;

import static java.util.Objects.isNull;

/**
 * The class to to build MPFMessageController
 */
public  class MPFMessageControllerBuilder {

    private MessageInternal messageInternal;
    private TLContext context;
    private MPFContext mpfContext;
    private TLObject payload;
    private TLMessageProcessor messageProcessor;
    private ModuleContext moduleContext;
    private ClassLoader classLoader;

    public MPFMessageControllerBuilder(){

    }

    public MPFMessageControllerBuilder withMPFMessageInternal(MessageInternal messageInternal) {
        this.messageInternal = messageInternal;
        return this;
    }

    public MPFMessageControllerBuilder withTLMessageProcessor(TLMessageProcessor messageProcessor) {
        this.messageProcessor = messageProcessor;
        return this;
    }

    public MPFMessageControllerBuilder withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    public MPFMessageControllerBuilder withModuleClassLoader(ClassLoader classLoader) {
        this.classLoader = classLoader;
        return this;
    }

    /**
     * The method to build MPFMessageController
     * @return      - a MPFMessageController instance for the incoming message
     */
    public MPFMessageController build() {

        preflightCheck();
        this.messageProcessor = getMessageProcessor();
        this.context = buildContext();
        this.mpfContext = buildMpfContext();
        this.payload = decodePayload();

        MPFIntermidateMessage mpfIntermidateMessage = new MPFIntermidateMessage(messageInternal, context,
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
        System.out.println("Using application verticle class");
        return Try.ofNullable(messageInternal.getMpfHeaderInternal().getPayloadSchemaName())
                .map(PojoSchemaUtils::getFullClassName)
                .flatMap(className -> Try.of(() -> ModuleClassLoader.getModuleClassLoader().loadClass(className)))
                //.flatMap(className -> Try.of(() -> classLoader.loadClass(className)))
                .flatMap(clazz -> Json.decodeValue(messageInternal.getPayload(), clazz))
                .map(tlObject -> (TLObject) tlObject)
                .orElseThrow(err -> new RuntimeException(err));
    }

    private void preflightCheck() {
        StringBuilder missing = new StringBuilder();
        if (isNull(messageInternal)) {
            missing.append(" messageInternal");
        }
        if (missing.length() != 0) {
            String errMsg = "Missing" + missing.toString();
            throw new IllegalArgumentException(errMsg);
        }
    }
}
