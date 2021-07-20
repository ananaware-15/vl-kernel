package com.tracelink.dnp.sdk.context.headers.js;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import org.graalvm.polyglot.HostAccess;

@JsClass(displayName = "EventHeaders",
        extend = CoreHeadersJs.class,
        description = "View the Event headers")
public class EventHeadersJs extends CoreHeadersJs implements EventHeaders {

    private final EventHeaders delegate;

    EventHeadersJs(EventHeaders delegate, JsWrapper jsWrapper) {
        super(delegate, jsWrapper);
        this.delegate = delegate;
    }

    @JsFunction(description = "Input event topic",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Input event topic"))
    @Override
    @HostAccess.Export
    public String eventTopic() {
        return delegate.eventTopic();
    }

    @JsFunction(description = "Return the publisher",
            parameters = {},
            returnType = @JsReturnType(type = String.class, description = "Publisher"))
    @Override
    @HostAccess.Export
    public String publisher() {
        return delegate.publisher();
    }
}
