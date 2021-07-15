package com.tracelink.dnp.sdk.context.headers.js;

import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "MessageHeaders",
        extend = CoreHeadersJs.class,
        description = "View the Message headers")
public class MessageHeadersJs extends CoreHeadersJs implements MessageHeaders {

    private final MessageHeaders delegate;

    MessageHeadersJs(MessageHeaders delegate, JsWrapper jsWrapper) {
        super(delegate, jsWrapper);
        this.delegate = delegate;
    }

    @JsFunction(description = "Input message type",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Input message type"))
    @Override
    @HostAccess.Export
    public String messageType() {
        return delegate.messageType();
    }

    @JsFunction(description = "Name of app that started the message handler chain",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Publishing application name"))
    @Override
    @HostAccess.Export
    public String publishingAppName() {
        return delegate.publishingAppName();
    }
}
