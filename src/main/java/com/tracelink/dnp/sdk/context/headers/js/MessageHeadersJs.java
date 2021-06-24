package com.tracelink.dnp.sdk.context.headers.js;

import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import org.graalvm.polyglot.HostAccess;

public class MessageHeadersJs extends CoreHeadersJs implements MessageHeaders {

    private final MessageHeaders delegate;

    MessageHeadersJs(MessageHeaders delegate, JsWrapper jsWrapper) {
        super(delegate, jsWrapper);
        this.delegate = delegate;
    }

    @Override
    @HostAccess.Export
    public String messageType() {
        return delegate.messageType();
    }

    @Override
    @HostAccess.Export
    public String publishingAppName() {
        return delegate.publishingAppName();
    }
}
