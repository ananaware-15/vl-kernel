package com.tracelink.dnp.sdk.tracing.impl;

import io.opentelemetry.api.trace.Span;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.spi.tracing.SpanKind;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.core.tracing.TracingPolicy;
import io.vertx.reactivex.core.Vertx;

public class TLOpenTelemetryClientImpl {

    private Vertx vertx;

    /**
     * Create a TLOpenTelemetryClientImpl.
     *
     * @param vertx - Vert.x instance
     */
    public TLOpenTelemetryClientImpl(Vertx vertx) {
        this.vertx = vertx;
    }

    public Object receiveRequest() {
        VertxTracer<Span, Span> tracer = ((VertxInternal) vertx).tracer();
        return new Object();
//        return tracer.receiveRequest(
//                ((VertxInternal) vertx).getContext(),
//                SpanKind.RPC,
//                TracingPolicy.PROPAGATE, )
    }
}
