/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.PayloadWrapper;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsEnum;
import com.tracelink.dnp.sdk.annotations.js.JsEnumValue;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.js.JsPromise;
import com.tracelink.dnp.sdk.context.worldview.js.s3.JsS3Type;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import org.apache.commons.lang3.NotImplementedException;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.Objects;

/**
 * Single Message implementation for passing messages to v2 message handlers.
 * Created by itopping on 13Dec2021
 */
@JsClass(displayName = "PayloadWrapper")
public class PayloadWrapperImplJs {
    Message message;
    PayloadWrapper.ResponseType responseType;
    MessageErrorJs messageError;
    GenericTLObject jsPayload;

    /**
     * Constructor
     *
     * @param message Message
     * @param payload Decoded payload for the message
     */
    public PayloadWrapperImplJs(Message message, TLObject payload) {
        this.message = message;
        jsPayload = (GenericTLObject) payload;
        responseType = PayloadWrapper.ResponseType.SUCCESS;
        messageError = Objects.nonNull(message.getMessageError())
                ? new MessageErrorJs(message.getMessageError())
                : new MessageErrorJs();
    }

    /**
     * Constructor to make a message for errors/timeouts
     *
     * @param message      Message
     * @param payload      Decoded payload for the message
     * @param responseType Type of the incoming response message
     * @param messageError Error for the incoming response message
     */
    public PayloadWrapperImplJs(Message message, TLObject payload, PayloadWrapper.ResponseType responseType,
                                MessageError messageError) {
        this.message = message;
        jsPayload = (GenericTLObject) payload;
        this.responseType = responseType;
        this.messageError = Objects.nonNull(messageError)
                ? new MessageErrorJs(messageError)
                : new MessageErrorJs();
    }

    @JsFunction(description = "Get the payload",
            parameters = {},
            returnType = @JsReturnType(type = GenericTLObject.class, description = "Payload"))
    @HostAccess.Export
    public Value getPayload() {
        return new JsWrapper().wrapForJavaScript(jsPayload);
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
        throw new NotImplementedException("Payload copying not yet implemented");
    }

    @JsFunction(description = "Get the presigned URL for the message in S3",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Presigned URL"))
    @HostAccess.Export
    public String getSignedURL() {
        throw new NotImplementedException("Signed URL retrieval not yet implemented");
    }

    @JsFunction(description = "Get the message type for the message",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Message type"))
    @HostAccess.Export
    public String getMessageType() {
        return message.getMessageType();
    }

    @JsFunction(description = "Get the step name for the message",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Step name"))
    @HostAccess.Export
    public String getStepName() {
        return message.getStepName();
    }

    @JsFunction(description = "Get the publishing app name for the message",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Publishing app name"))
    @HostAccess.Export
    public String getPublishingAppName() {
        return message.getContext().getHeaders().getContext().getAppName();
    }

    @JsFunction(description = "Get the response type for the message; SUCCESS, TIMEOUT, or ERROR",
            parameters = {},
            returnType = @JsReturnType(type = ResponseTypeJs.class, description = "Response type enum"))
    @HostAccess.Export
    public String getResponseType() {
        return responseType.name();
    }

    @JsFunction(description = "Get the error details for the message, if the message is an error",
            parameters = {},
            returnType = @JsReturnType(type = MessageErrorJs.class, description = "Error details"))
    @HostAccess.Export
    public Value getMessageError() {
        return new JsWrapper().wrapForJavaScript(messageError);
    }

    @JsFunction(description = "Get the ID for the request that spawned the message. Only used in Scatter/Gather",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Request's ID"))
    @HostAccess.Export
    public String getRequestId() {
        throw new NotImplementedException("Scatter/Gather not yet implemented");
    }

    @JsFunction(description = "Get the message type for the request that spawned the message."
            + " Only used in Scatter/Gather",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Request's message type"))
    @HostAccess.Export
    public String getRequestMessageType() {
        throw new NotImplementedException("Scatter/Gather not yet implemented");
    }

    @JsEnum(displayName = "ResponseType",
            values = {
                    @JsEnumValue(name = "SUCCESS", value = "SUCCESS"),
                    @JsEnumValue(name = "TIMEOUT", value = "TIMEOUT"),
                    @JsEnumValue(name = "ERROR", value = "ERROR")
            })
    private static class ResponseTypeJs {
    }
}
