package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.ContextUtils;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;

public class DefaultContext implements Context {

    Map<String, Object> configuration;
    EventHeaders eventHeaders;
    Clients client;
    ContextLogger logger;
    ContextUtils utils;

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

    @Override
    public ContextLogger log() {
        return logger;
    }

    @Override
    public ContextUtils utils() {
        return utils;
    }

    public static final class DefaultContextBuilder {
        Map<String, Object> configuration;
        DefaultEventHeaders eventHeaders;
        Clients client;
        ContextLogger logger;
        Vertx vertx;

        private DefaultContextBuilder() {
        }

        public DefaultContextBuilder withVertx(Vertx vertx) {
            this.vertx = vertx;
            return this;
        }

        public DefaultContextBuilder withConfiguration(Map<String, Object> configuration) {
            this.configuration = configuration;
            return this;
        }

        public DefaultContextBuilder withEventHeaders(HeadersInternalRequestHeaderV2 eventHeaders) {
            this.eventHeaders = new DefaultEventHeaders(eventHeaders);
            return this;
        }

        public DefaultContextBuilder withClients(Clients client) {
            this.client = client;
            return this;
        }

        public DefaultContextBuilder withLogger(ContextLogger logger) {
            this.logger = logger;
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
            defaultContext.logger = this.logger;
            defaultContext.utils = new DefaultContextUtils(vertx, configuration, eventHeaders, client, logger);
            return defaultContext;
        }
    }
}
