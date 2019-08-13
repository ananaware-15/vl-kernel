package com.tracelink.tde.sdk.context;

import com.tracelink.tde.api.context.Clients;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.EventHeaders;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;

import java.util.Map;

public class DefaultContext implements Context {

    Map<String, Object> configuration;
    EventHeaders eventHeaders;
    Clients client;

    private DefaultContext() {
    }

    public static DefaultContextBuilder builder() {
        return new DefaultContextBuilder();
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


    public static final class DefaultContextBuilder {
        Map<String, Object> configuration;
        EventHeaders eventHeaders;
        Clients client;

        private DefaultContextBuilder() {
        }

        public DefaultContextBuilder withConfiguration(Map<String, Object> configuration) {
            this.configuration = configuration;
            return this;
        }

        public DefaultContextBuilder withEventHeaders(EventHeaders eventHeaders) {
            this.eventHeaders = eventHeaders;
            return this;
        }

        public DefaultContextBuilder withEventHeaders(HeadersInternalRequestHeaderV1 eventHeaders) {
            this.eventHeaders = new DefaultEventHeaders(eventHeaders);
            return this;
        }

        public DefaultContextBuilder withClients(Clients client) {
            this.client = client;
            return this;
        }

        /**
         * Creates a default context from information given by builder methods
         * @return Default context
         */
        public DefaultContext build() {
            DefaultContext defaultContext = new DefaultContext();
            defaultContext.eventHeaders = this.eventHeaders;
            defaultContext.client = this.client;
            defaultContext.configuration = this.configuration;
            return defaultContext;
        }
    }
}
