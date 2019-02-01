package com.tracelink.helloworld.mock;

import com.tracelink.sdk.context.Configuration;
import com.tracelink.sdk.context.Container;
import com.tracelink.sdk.context.EventHeaders;
import com.tracelink.sdk.context.TLContext;

public class MockContext implements TLContext {

    public EventHeaders eventHeaders() {
        return null;
    }

    public Configuration configuration() {
        return null;
    }

    public Container container() {
        return new MockContainer();
    }
}
