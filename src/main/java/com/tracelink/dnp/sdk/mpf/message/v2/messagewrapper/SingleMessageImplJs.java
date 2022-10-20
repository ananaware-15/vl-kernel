/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.js.JsPromise;
import com.tracelink.dnp.sdk.context.worldview.js.s3.JsS3Type;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.JsAny;
import com.tracelink.dnp.sdk.models.js.JsGeneric;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Map;

/**
 * Single Message implementation for passing messages to JS v2 message handlers.
 * Created by itopping on 13Dec2021
 */
@JsClass(displayName = "SingleMessage", isGeneric = true)
public class SingleMessageImplJs implements MPFMessageJs {
    String messageProcessingId;
    Map<String, String> contextVariables;
    PayloadWrapperImplJs payloadWrapper;

    /**
     * Constructor
     *
     * @param intermediateMessageV2 Intermediate message
     * @param payload               Payload
     */
    public SingleMessageImplJs(MPFIntermediateMessageV2 intermediateMessageV2, TLObject payload) {
        payloadWrapper = new PayloadWrapperImplJs(intermediateMessageV2.getMessage(), payload);
        messageProcessingId = intermediateMessageV2.getMessage().getMessageProcessingId();
        contextVariables = intermediateMessageV2.getMessage().getContextVariables();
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
            returnType = @JsReturnType(type = JsGeneric.class, description = "Context variable map"))
    @HostAccess.Export
    public Value getContextVariables() {
        return new JsWrapper().wrapForJavaScript(contextVariables);
    }

    @JsFunction(description = "Get the payload",
            parameters = {},
            returnType = @JsReturnType(type = JsGeneric.class, description = "Payload"))
    @HostAccess.Export
    public Value getPayload() {
        return payloadWrapper.getPayload();
    }

    @JsFunction(description = "Copies a payload from one location in S3 to another",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "bucketType",
                            description = "Type of S3 bucket to copy to"),
                    @JsParameter(type = String.class,
                            name = "relativeS3FileLocation",
                            description = "Destination to copy the payload to")
            },
            returnType = @JsReturnType(
                    type = JsPromise.class,
                    description = "Promise for copying payload"))
    @HostAccess.Export
    public Value copyPayload(String bucketType, String relativeS3FileLocation) {
        return payloadWrapper.copyPayload(bucketType, relativeS3FileLocation);
    }

    @JsFunction(description = "Get the presigned URL for the message in S3",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Presigned URL"))
    @HostAccess.Export
    public String getSignedURL() {
        return payloadWrapper.getSignedURL();
    }

    @JsFunction(description = "Get the payload wrapper for the message",
            parameters = {},
            returnType = @JsReturnType(type = PayloadWrapperImplJs.class, description = "Payload wrapper"))
    @HostAccess.Export
    public PayloadWrapperImplJs getPayloadWrapper() {
        return payloadWrapper;
    }
}
