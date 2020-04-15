package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.vertx.reactivex.core.Vertx;

public abstract class DnpContextBuilderBase<S extends DnpContextBuilderBase<S>> {

    private JsonObject config;
    private HeadersInternalRequestHeaderV2 eventHeaders;
    private ContextLogger logger;
    private Vertx vertx;

    public JsonObject getConfig() {
        return config;
    }

    public S withConfig(JsonObject config) {
        this.config = config;
        return self();
    }

    public HeadersInternalRequestHeaderV2 getEventHeaders() {
        return eventHeaders;
    }

    public S withEventHeaders(HeadersInternalRequestHeaderV2 eventHeaders) {
        this.eventHeaders = eventHeaders;
        return self();
    }

    public ContextLogger getLogger() {
        return logger;
    }

    public S withLogger(ContextLogger logger) {
        this.logger = logger;
        return self();
    }

    public Vertx getVertx() {
        return vertx;
    }

    public S withVertx(Vertx vertx) {
        this.vertx = vertx;
        return self();
    }

    @SuppressWarnings("unchecked")
    private S self() {
        return (S) this;
    }
}
