/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.annotations.PolyglotHostObject;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.JsGeneric;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Map;

/**
 * Single Message implementation for passing messages to JS v2 message handlers.
 * Created by itopping on 13Dec2021
 */
@JsClass(displayName = "SingleMessage", isGeneric = true)
@PolyglotHostObject
public class SingleMessageImplJs implements MPFMessageJs {

    private final String messageProcessingId;
    private final Map<String, String> contextVariables;
    private final PayloadWrapperImplJs payloadWrapper;
    private final PolyglotInterop interop;
    private final String parentProcessingId;

    /**
     * Constructor
     *
     * @param intermediateMessageV2 Intermediate message
     * @param payload               Payload
     */
    public SingleMessageImplJs(MPFIntermediateMessageV2 intermediateMessageV2, TLObject payload) {
        DnpContextJs context = (DnpContextJs) intermediateMessageV2.getContext();
        interop = context.getPolyglotInterop();
        payloadWrapper = new PayloadWrapperImplJs(intermediateMessageV2.getMessage(), payload, interop,
                intermediateMessageV2.getContextLogger());
        messageProcessingId = intermediateMessageV2.getMessage().getMessageProcessingId();
        contextVariables = intermediateMessageV2.getMessage().getContextVariables();
        parentProcessingId = intermediateMessageV2.getMessage().getParentProcessingId();
    }

    @JsFunction(description = "Get the message processing ID",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Message processing ID"))
    @HostAccess.Export
    public String getMessageProcessingId() {
        return messageProcessingId;
    }

    @JsFunction(description = "Get the context variables for the message",
            parameters = {},
            returnType = @JsReturnType(type = GenericTLObject.class, description = "Context variable map"))
    @HostAccess.Export
    public Value getContextVariables() {
        return interop.toGuestObject(contextVariables);
    }

    @JsFunction(description = "Get the payload",
            parameters = {},
            returnType = @JsReturnType(type = JsGeneric.class, description = "Payload"))
    @HostAccess.Export
    public Value getPayload() {
        return payloadWrapper.getPayload();
    }

    @JsFunction(description = "Get the payload wrapper for the message",
            parameters = {},
            returnType = @JsReturnType(type = PayloadWrapperImplJs.class, description = "Payload wrapper"))
    @HostAccess.Export
    public PayloadWrapperImplJs getPayloadWrapper() {
        return payloadWrapper;
    }

    @JsFunction(description = "Get the parent processing ID for the message",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Parent Processing ID"))
    @HostAccess.Export
    public String getParentProcessingId() {
        return parentProcessingId;
    }
}
