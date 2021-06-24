package com.tracelink.dnp.sdk.context.headers.js;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import org.graalvm.polyglot.HostAccess;

public class HeadersJs implements Headers {

    private final EventHeaders eventHeaders;
    private final MessageHeaders messageHeaders;

    public HeadersJs(Headers headers, JsWrapper jsWrapper) {
        this.eventHeaders = new EventHeadersJs(headers.event(), jsWrapper);
        this.messageHeaders = new MessageHeadersJs(headers.message(), jsWrapper);
    }

    @Override
    @HostAccess.Export
    public EventHeaders event() {
        return eventHeaders;
    }

    @Override
    @HostAccess.Export
    public MessageHeaders message() {
        return messageHeaders;
    }
}
