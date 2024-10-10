package io.vertx.tracing.opentelemetry;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;

import java.util.Objects;

public class TLOperation {

    private final Span span;
    private final Scope scope;

    public TLOperation(Span span, Scope scope) {
        this.span = Objects.requireNonNull(span);
        this.scope = Objects.requireNonNull(scope);
    }

    public Span span() {
        return span;
    }

    public Scope scope() {
        return scope;
    }
}
