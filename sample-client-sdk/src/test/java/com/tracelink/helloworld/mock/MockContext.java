package com.tracelink.helloworld.mock;

import com.sdk.context.Configuration;
import com.sdk.context.Container;
import com.sdk.context.EventHeaders;
import com.sdk.context.TLContext;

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
