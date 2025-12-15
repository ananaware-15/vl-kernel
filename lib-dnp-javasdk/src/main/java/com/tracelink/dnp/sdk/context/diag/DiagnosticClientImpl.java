package com.tracelink.dnp.sdk.context.diag;

import com.tracelink.dnp.api.context.diag.DiagnosticClient;
import com.tracelink.dnp.api.context.diag.TracingClient;
import com.tracelink.dnp.polyglot.annotations.PolyglotHostAccess;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;

@JsClass(displayName = "DiagnosticClient", description = "Provides access to the diagnostic client")
public class DiagnosticClientImpl implements DiagnosticClient {

    private final TracingClient tracingClient;

    public DiagnosticClientImpl(DnpContextBuilder builder) {
        this.tracingClient = new TracingClientImpl(builder);
    }

    @JsFunction(description = "Provides access to the tracing client",
            parameters = {},
            returnType = @JsReturnType(type = TracingClientImpl.class))
    @PolyglotHostAccess
    @Override
    public TracingClient trace() {
        return tracingClient;
    }
}
