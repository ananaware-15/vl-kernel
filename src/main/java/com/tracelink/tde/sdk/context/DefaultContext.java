package com.tracelink.tde.sdk.context;

import com.google.common.collect.Maps;
import com.tracelink.tde.api.context.Clients;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.EventHeaders;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;

import java.util.HashMap;
import java.util.Map;

public class DefaultContext implements Context {

    Map<String, Object> configuration;
    EventHeaders eventHeaders;
    Clients client;

    public DefaultContext(HeadersInternalRequestHeaderV1 requestHeaderV1) {
        this.eventHeaders = new DefaultEventHeaders(requestHeaderV1);
        this.configuration = Maps.newHashMap();
    }

    /**
     * Constructor with headers and client
     * @param requestHeaderV1 the request headers
     * @param clients the clients
     */
    public DefaultContext(HeadersInternalRequestHeaderV1 requestHeaderV1, Clients clients) {
        this.eventHeaders = new DefaultEventHeaders(requestHeaderV1);
        this.client = clients;
        this.configuration = Maps.newHashMap();
    }

    /**
     * Constructor with and client
     * @param clients the clients
     */
    public DefaultContext(Clients clients) {
        this.eventHeaders = null;
        this.client = clients;
        this.configuration = Maps.newHashMap();
    }

    /**
     * Constructor with and client and configuration
     * @param clients          - the clients
     * @param configuration    - the configurations
     */
    public DefaultContext(Clients clients, Map<String, Object> configuration) {
        this.eventHeaders = null;
        this.client = clients;
        this.configuration = configuration;
    }

    /**
     * Constructor with and client and configuration and headers
     * @param clients           - the clients
     * @param configuration     - the configurations
     * @param requestHeaderV1   - the headers
     */
    public DefaultContext(Clients clients, Map<String, Object> configuration,
                          HeadersInternalRequestHeaderV1 requestHeaderV1) {
        this.eventHeaders = new DefaultEventHeaders(requestHeaderV1);
        this.client = clients;
        this.configuration = configuration;
    }

    @Override
    public EventHeaders eventHeaders() {
        return eventHeaders;
    }

    @Override
    public Map<String, Object> configuration() {
        return configuration;
    }

    @Override
    public Clients client() {
        return client;
    }
}
