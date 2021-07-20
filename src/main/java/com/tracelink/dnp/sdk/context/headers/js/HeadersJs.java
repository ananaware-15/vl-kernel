package com.tracelink.dnp.sdk.context.headers.js;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "Headers",
        description = "Provides access to Event and Message headers")
public class HeadersJs implements Headers {

    private final EventHeaders eventHeaders;
    private final MessageHeaders messageHeaders;

    public HeadersJs(Headers headers, JsWrapper jsWrapper) {
        this.eventHeaders = new EventHeadersJs(headers.event(), jsWrapper);
        this.messageHeaders = new MessageHeadersJs(headers.message(), jsWrapper);
    }

    @JsFunction(description = "View the Event headers",
            parameters = {},
            returnType = @JsReturnType(type = EventHeadersJs.class))
    @Override
    @HostAccess.Export
    public EventHeaders event() {
        return eventHeaders;
    }

    @JsFunction(description = "View the Message headers",
            parameters = {},
            returnType = @JsReturnType(type = MessageHeadersJs.class))
    @Override
    @HostAccess.Export
    public MessageHeaders message() {
        return messageHeaders;
    }
}
