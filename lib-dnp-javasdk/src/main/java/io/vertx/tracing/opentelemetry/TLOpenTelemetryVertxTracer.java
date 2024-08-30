package io.vertx.tracing.opentelemetry;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapSetter;
import io.vertx.core.Context;
import io.vertx.core.spi.tracing.SpanKind;
import io.vertx.core.spi.tracing.TagExtractor;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.core.tracing.TracingPolicy;

import java.util.Map;
import java.util.function.BiConsumer;

public class TLOpenTelemetryVertxTracer implements VertxTracer<TLOperation, TLOperation> {
    private static final TextMapGetter<Iterable<Map.Entry<String, String>>> getter = new HeadersPropagatorGetter();
    private static final TextMapSetter<BiConsumer<String, String>> setter = new HeadersPropagatorSetter();

    private final Tracer tracer;
    private final ContextPropagators propagators;

    /**
     * Create a new TLOpenTelemetryVertxTracer.
     *
     * @param openTelemetry - OpenTelemetry instance
     */
    public TLOpenTelemetryVertxTracer(final OpenTelemetry openTelemetry) {
        this.tracer = openTelemetry.getTracer("io.vertx");
        this.propagators = openTelemetry.getPropagators();
    }

    @Override
    public <R> TLOperation receiveRequest(
            final Context context,
            final SpanKind kind,
            final TracingPolicy policy,
            final R request,
            final String operation,
            final Iterable<Map.Entry<String, String>> headers,
            final TagExtractor<R> tagExtractor) {

        if (TracingPolicy.IGNORE.equals(policy)) {
            return null;
        }

        io.opentelemetry.context.Context otelCtx;
        if ((otelCtx = VertxContextStorageProvider.VertxContextStorage.INSTANCE.current()) == null) {
            otelCtx = io.opentelemetry.context.Context.root();
        }

        otelCtx = propagators.getTextMapPropagator().extract(otelCtx, headers, getter);

        // If no span, and policy is PROPAGATE, then don't create the span
        if (Span.fromContextOrNull(otelCtx) == null && TracingPolicy.PROPAGATE.equals(policy)) {
            return null;
        }

        io.opentelemetry.api.trace.SpanKind spanKind = SpanKind.RPC.equals(kind) ? io.opentelemetry.api.trace.SpanKind.SERVER : io.opentelemetry.api.trace.SpanKind.CONSUMER;

        SpanBuilder spanBuilder = tracer
                .spanBuilder(operation)
                .setParent(otelCtx)
                .setSpanKind(spanKind);

        Span span = reportTagsAndStart(spanBuilder, request, tagExtractor, false);
        Scope scope = VertxContextStorageProvider.VertxContextStorage.INSTANCE.attach(context, span.storeInContext(otelCtx));

        return new TLOperation(span, scope);
    }

    // tags need to be set before start, otherwise any sampler registered won't have access to it
    private <T> Span reportTagsAndStart(SpanBuilder span, T obj, TagExtractor<T> tagExtractor, boolean client) {
        Attributes attributes = processTags(obj, tagExtractor, client);
        span.setAllAttributes(attributes);
        return span.startSpan();
    }

    private static <T> Attributes processTags(T obj, TagExtractor<T> tagExtractor, boolean client) {
        AttributesBuilder builder = Attributes.builder();
        int len = tagExtractor.len(obj);
        boolean receivedDbSystem = false;
        for (int idx = 0; idx < len; idx++) {
            String name = tagExtractor.name(obj, idx);
            String value = tagExtractor.value(obj, idx);
            switch (name) { // TODO EXTEND THIS TO ADD OTHER ATTRIBUTES
                case "peer.address":
                    builder.put("network.peer.address", value);
                    builder.put(name, value);
                    break;
                case "peer.port":
                    builder.put("network.peer.port", value);
                    builder.put(name, value);
                    break;
                case "message_bus.destination":
                    builder.put("messaging.destination.name", value);
                    builder.put(name, value);
                    break;
                case "message_bus.system":
                    builder.put("messaging.system", value);
                    break;
                case "message_bus.operation":
                    builder.put("messaging.operation", value);
                    break;
                case "db.type":
                    if (!receivedDbSystem) {
                        builder.put("db.system", value);
                    }
                    builder.put(name, value);
                    break;
                case "db.system":
                    receivedDbSystem = true;
                    builder.put(name, value);
                    break;
                case "http.method":
                    builder.put("http.request.method", value);
                    builder.put(name, value);
                    break;
                case "http.url":
                    if (client) {
                        builder.put("url.full", value);
                    }
                    builder.put(name, value);
                    break;
                case "http.status_code":
                    builder.put("http.response.status_code", value);
                    builder.put(name, value);
                    break;
                case "http.path":
                    builder.put("url.path", value);
                    break;
                case "http.query":
                    builder.put("url.query", value);
                    break;
                default:
                    builder.put(name, value);
            }
        }
        return builder.build();
    }
}
