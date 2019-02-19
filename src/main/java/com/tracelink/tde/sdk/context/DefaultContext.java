package com.tracelink.tde.sdk.context;

import com.tracelink.tde.api.context.Clients;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.EventHeaders;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;

import java.util.Map;

public class DefaultContext implements Context {

    EventHeaders eventHeaders;
    Clients client;

    public DefaultContext(HeadersInternalRequestHeaderV1 requestHeaderV1) {
        this.eventHeaders = new DefaultEventHeaders(requestHeaderV1);
    }

    public DefaultContext(HeadersInternalRequestHeaderV1 requestHeaderV1, Clients clients) {
        this.eventHeaders = new DefaultEventHeaders(requestHeaderV1);
        this.client = clients;
    }

    @Override
    public EventHeaders eventHeaders() {
        return eventHeaders;
    }

    @Override
    public Map<String, Object> configuration() {
        return null;
    }

    @Override
    public Clients client() {
        return client;
    }
}
