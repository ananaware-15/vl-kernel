package com.tracelink.dnp.sdk.context.headers.js;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import org.graalvm.polyglot.HostAccess;

public class EventHeadersJs extends CoreHeadersJs implements EventHeaders {

    private final EventHeaders delegate;

    EventHeadersJs(EventHeaders delegate, JsWrapper jsWrapper) {
        super(delegate, jsWrapper);
        this.delegate = delegate;
    }

    @Override
    @HostAccess.Export
    public String eventTopic() {
        return delegate.eventTopic();
    }

    @Override
    @HostAccess.Export
    public String publisher() {
        return delegate.publisher();
    }
}
