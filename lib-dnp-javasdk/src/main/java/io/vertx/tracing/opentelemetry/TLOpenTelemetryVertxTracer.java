package io.vertx.tracing.opentelemetry;

import com.tracelink.dnp.adminutils.tracing.LocalOTelContextMap;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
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
import io.vertx.core.impl.logging.Logger;
import io.vertx.core.spi.tracing.SpanKind;
import io.vertx.core.spi.tracing.TagExtractor;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.core.tracing.TracingPolicy;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Map;
import java.util.function.BiConsumer;

/**
 * Custom implementation of <code>VertxTracer</code> for greater ease of use and injection of logging, etc.
 * Primarily based on <code>io.vertx.tracing.opentelemetry.OpenTelemetryTracer</code>.
 */
public class TLOpenTelemetryVertxTracer implements VertxTracer<TLOperation, TLOperation> {

    private static final TextMapGetter<Iterable<Map.Entry<String, String>>> GETTER = new HeadersPropagatorGetter();
    private static final TextMapSetter<BiConsumer<String, String>> SETTER = new HeadersPropagatorSetter();
    private static final String RECEIVE_REQ_METHOD_NAME = "RRQ";
    private static final String SEND_REQ_METHOD_NAME = "SRQ";
    private static final String RECEIVE_RES_METHOD_NAME = "RRS";
    private static final String SEND_RES_METHOD_NAME = "SRS";
    private static final String INITIATE_SPAN_METHOD_NAME = "IIS";

    private final Tracer tracer;
    private final ContextPropagators propagators;
    private final Logger logger;

    /**
     * Create a new TLOpenTelemetryVertxTracer.
     *
     * @param openTelemetry - OpenTelemetry instance
     * @param logger        - context logger
     */
    public TLOpenTelemetryVertxTracer(final OpenTelemetry openTelemetry, Logger logger) {
        this.tracer = openTelemetry.getTracer("io.vertx");
        this.propagators = openTelemetry.getPropagators();
        this.logger = logger;
    }

    // TODO Put in another class
    public <R> TLOperation initiateInternalSpan(
            final Context context,
            final SpanKind kind,
            final TracingPolicy policy,
            final R request,
            final String operation,
            final Iterable<Map.Entry<String, String>> headers,
            final TagExtractor<R> tagExtractor) {

        if (logger.isDebugEnabled()) {
            logger.debug(formatLog(INITIATE_SPAN_METHOD_NAME, operation, "Initiating internal span..."));
        }

        // Filter out operations with tracing policy set to IGNORE
        if (TracingPolicy.IGNORE.equals(policy)) {
            if (logger.isDebugEnabled()) {
                logger.debug(formatLog(INITIATE_SPAN_METHOD_NAME, operation,
                        "Tracing policy is set to IGNORE, not creating span."));
            }
            return null;
        }

        // Extract tags from input
        Pair<Attributes, String> attributesAndProcessingId = processTags(request, tagExtractor, true);
        if (logger.isDebugEnabled()) {
            logger.debug(formatLog(INITIATE_SPAN_METHOD_NAME, operation,
                    "Processing ID: " + attributesAndProcessingId.getRight()));
        }

        // Get OTel context from local map
        io.opentelemetry.context.Context otelCtx =
                LocalOTelContextMap.get(attributesAndProcessingId.getRight());

        if (otelCtx == null) {
            if (!TracingPolicy.ALWAYS.equals(policy)) {
                if (logger.isDebugEnabled()) {
                    logger.debug(formatLog(INITIATE_SPAN_METHOD_NAME, operation,
                            "OTel context is null and tracing policy is not ALWAYS, not creating span."));
                }
                return null;
            }
            otelCtx = io.opentelemetry.context.Context.root();
        }

        io.opentelemetry.api.trace.SpanKind spanKind = io.opentelemetry.api.trace.SpanKind.INTERNAL;

        SpanBuilder spanBuilder = tracer.spanBuilder(operation)
                .setParent(otelCtx)
                .setSpanKind(spanKind);

        if (logger.isDebugEnabled()) {
            logger.debug(formatLog(INITIATE_SPAN_METHOD_NAME, operation, "Creating span..."));
        }
        Span span = startSpan(spanBuilder, attributesAndProcessingId.getLeft());

        // Put OTel context in local map. This way, it can be retrieved when downstream spans are generated.
        LocalOTelContextMap.put(attributesAndProcessingId.getRight(), otelCtx);

        if (logger.isDebugEnabled()) {
            logger.debug(formatLog(INITIATE_SPAN_METHOD_NAME, operation, "Processed internal span."));
        }
        return new TLOperation(span, Scope.noop());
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

        if (logger.isDebugEnabled()) {
            logger.debug(formatLog(RECEIVE_REQ_METHOD_NAME, operation, "Receiving request..."));
        }

        // Filter out operations with tracing policy set to IGNORE
        if (TracingPolicy.IGNORE.equals(policy)) {
            if (logger.isDebugEnabled()) {
                logger.debug(formatLog(RECEIVE_REQ_METHOD_NAME, operation,
                        "Tracing policy is set to IGNORE, not creating span."));
            }
            return null;
        }

        // Filter out operations that are not generated by the Opus system (i.e. Vert.x-generated spans)
        if (request instanceof OperationInformation) {
            if (logger.isDebugEnabled()) {
                logger.debug(formatLog(RECEIVE_REQ_METHOD_NAME, operation,
                        "Operation is Opus-generated, continuing with span creation..."));
            }
        } else {
            if (logger.isDebugEnabled()) {
                logger.debug(formatLog(RECEIVE_REQ_METHOD_NAME, operation,
                        "Operation is not Opus-generated, not creating span."));
            }
            return null;
        }

        io.opentelemetry.context.Context otelCtx;
        if ((otelCtx = TLVertxContextStorageProvider.TLVertxContextStorage.INSTANCE.current()) == null) {
            otelCtx = io.opentelemetry.context.Context.root();
        }

        if (logger.isDebugEnabled()) {
            logTraceParentAndState(headers, operation);
        }

        // Extract OTel context from incoming Vert.x headers
        if (logger.isDebugEnabled()) {
            logger.debug(formatLog(RECEIVE_REQ_METHOD_NAME, operation, "Extracting OTel context..."));
        }
        otelCtx = propagators.getTextMapPropagator().extract(otelCtx, headers, GETTER);

        // If no span, and policy is PROPAGATE, then don't create the span
        if (Span.fromContextOrNull(otelCtx) == null && TracingPolicy.PROPAGATE.equals(policy)) {
            if (logger.isDebugEnabled()) {
                logger.debug(formatLog(RECEIVE_REQ_METHOD_NAME, operation,
                        "Parent not detected, not creating span."));
            }
            return null;
        }

        io.opentelemetry.api.trace.SpanKind spanKind = SpanKind.RPC.equals(kind)
                ? io.opentelemetry.api.trace.SpanKind.SERVER
                : io.opentelemetry.api.trace.SpanKind.CONSUMER;

        SpanBuilder spanBuilder = tracer
                .spanBuilder(operation)
                .setParent(otelCtx)
                .setSpanKind(spanKind);

        // Start span
        if (logger.isDebugEnabled()) {
            logger.debug(formatLog(RECEIVE_REQ_METHOD_NAME, operation, "Creating span..."));
        }
        Pair<Span, String> spanAndProcessingId = reportTagsAndStart(spanBuilder, request, tagExtractor, false);

        Span span = spanAndProcessingId.getLeft();
        String processingId = spanAndProcessingId.getRight();
        if (logger.isDebugEnabled()) {
            logger.debug(formatLog(RECEIVE_REQ_METHOD_NAME, operation, "Processing ID: " + processingId));
        }

        // Create scope
        if (logger.isDebugEnabled()) {
            logger.debug(formatLog(RECEIVE_REQ_METHOD_NAME, operation, "Creating scope..."));
        }
        otelCtx = span.storeInContext(otelCtx);
        Scope scope = TLVertxContextStorageProvider.TLVertxContextStorage.INSTANCE.attach(context, otelCtx);

        // Put OTel context in local map. This way, it can be retrieved when this PROCESS_EVENT operation
        // triggers sending a request to another app, thereby associating the SEND_EVENT operation with the
        // same trace as this PROCESS_EVENT operation.
        LocalOTelContextMap.put(processingId, otelCtx);

        if (logger.isDebugEnabled()) {
            logger.debug(formatLog(RECEIVE_REQ_METHOD_NAME, operation, "Processed request receipt."));
        }
        return new TLOperation(span, scope);
    }

    @Override
    public <R> void sendResponse(
            final Context context,
            final R response,
            final TLOperation operation,
            final Throwable failure,
            final TagExtractor<R> tagExtractor) {
        if (operation != null) {
            String processingId = end(operation, response, tagExtractor, failure, false);
            if (logger.isDebugEnabled()) {
                logger.debug(formatLog(SEND_RES_METHOD_NAME, "-", "Processing ID: " + processingId));
            }
            LocalOTelContextMap.remove(processingId);
        }
    }

    private static <R> String end(TLOperation operation,
                                  R response,
                                  TagExtractor<R> tagExtractor,
                                  Throwable failure,
                                  boolean client) {
        Span span = operation.span();
        String processingId = "";
        try {
            if (failure != null) {
                span.recordException(failure);
            }
            if (response != null) {
                Pair<Attributes, String> attributesAndProcessingId = processTags(response, tagExtractor, client);
                Attributes attributes = attributesAndProcessingId.getLeft();
                processingId = attributesAndProcessingId.getRight();
                span.setAllAttributes(attributes);
            }
            span.end();
        } finally {
            operation.scope().close();
        }
        return processingId;
    }

    @Override
    public <R> TLOperation sendRequest(
            final Context context,
            final SpanKind kind,
            final TracingPolicy policy,
            final R request,
            final String operation,
            final BiConsumer<String, String> headers,
            final TagExtractor<R> tagExtractor) {
        if (logger.isDebugEnabled()) {
            logger.debug(formatLog(SEND_REQ_METHOD_NAME, operation, "Sending request..."));
        }

        // Filter out operations with tracing policy set to IGNORE
        if (TracingPolicy.IGNORE.equals(policy) || request == null) {
            if (logger.isDebugEnabled()) {
                logger.debug(formatLog(SEND_REQ_METHOD_NAME, operation,
                        "Tracing policy is set to IGNORE, not creating span."));
            }
            return null;
        }

        // Filter out operations that are not generated by the Opus system (i.e. Vert.x-generated spans)
        if (request instanceof OperationInformation) {
            if (logger.isDebugEnabled()) {
                logger.debug(formatLog(SEND_REQ_METHOD_NAME, operation,
                        "Operation is Opus-generated, continuing with span creation..."));
            }
        } else {
            if (logger.isDebugEnabled()) {
                logger.debug(formatLog(SEND_REQ_METHOD_NAME, operation,
                        "Operation is not Opus-generated, not creating span."));
            }
            return null;
        }

        // Extract tags from input
        Pair<Attributes, String> attributesAndProcessingId = processTags(request, tagExtractor, true);
        if (logger.isDebugEnabled()) {
            logger.debug(formatLog(SEND_REQ_METHOD_NAME, operation,
                    "Processing ID: " + attributesAndProcessingId.getRight()));
        }

        // Get OTel context from local map
        io.opentelemetry.context.Context otelCtx =
                LocalOTelContextMap.get(attributesAndProcessingId.getRight());

        if (otelCtx == null) {
            if (!TracingPolicy.ALWAYS.equals(policy)) {
                if (logger.isDebugEnabled()) {
                    logger.debug(formatLog(SEND_REQ_METHOD_NAME, operation,
                            "OTel context is null and tracing policy is not ALWAYS, not creating span."));
                }
                return null;
            }
            otelCtx = io.opentelemetry.context.Context.root();
        }

        io.opentelemetry.api.trace.SpanKind spanKind = SpanKind.RPC.equals(kind)
                ? io.opentelemetry.api.trace.SpanKind.CLIENT
                : io.opentelemetry.api.trace.SpanKind.PRODUCER;

        SpanBuilder spanBuilder = tracer.spanBuilder(operation)
                .setParent(otelCtx)
                .setSpanKind(spanKind);

        if (logger.isDebugEnabled()) {
            logger.debug(formatLog(SEND_REQ_METHOD_NAME, operation, "Creating span..."));
        }
        Span span = startSpan(spanBuilder, attributesAndProcessingId.getLeft());

        // Inject OTel context into outgoing Vert.x headers
        if (logger.isDebugEnabled()) {
            logger.debug(formatLog(SEND_REQ_METHOD_NAME, operation,
                    "Injecting trace headers into OTel context..."));
        }
        otelCtx = otelCtx.with(span);
        propagators.getTextMapPropagator().inject(otelCtx, headers, SETTER);

        if (logger.isDebugEnabled()) {
            logger.debug(formatLog(SEND_REQ_METHOD_NAME, operation, "Processed request sending."));
        }
        return new TLOperation(span, Scope.noop());
    }

    @Override
    public <R> void receiveResponse(
            final Context context,
            final R response,
            final TLOperation operation,
            final Throwable failure,
            final TagExtractor<R> tagExtractor) {
        if (operation != null) {
            end(operation, response, tagExtractor, failure, true);
        }
    }

    private String formatLog(String methodName, String operationName, String logString) {
        return String.format("TLOpenTelemetryVertxTracer: [%s] [%s] %s", methodName, operationName, logString);
    }

    // Tags need to be set before start, otherwise any sampler registered won't have access to it
    private <T> Pair<Span, String> reportTagsAndStart(SpanBuilder span,
                                                      T obj,
                                                      TagExtractor<T> tagExtractor,
                                                      boolean client) {
        Pair<Attributes, String> attributesAndProcessingId = processTags(obj, tagExtractor, client);
        return Pair.of(startSpan(span, attributesAndProcessingId.getLeft()), attributesAndProcessingId.getRight());
    }

    private static Span startSpan(SpanBuilder span, Attributes attributes) {
        span.setAllAttributes(attributes);
        return span.startSpan();
    }

    private static <T> Pair<Attributes, String> processTags(T obj, TagExtractor<T> tagExtractor, boolean client) {
        AttributesBuilder builder = Attributes.builder();
        int len = tagExtractor.len(obj);
        boolean receivedDbSystem = false;
        String processingId = "";
        for (int idx = 0; idx < len; idx++) {
            String name = tagExtractor.name(obj, idx);
            String value = tagExtractor.value(obj, idx);
            switch (name) {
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
                case "spanOperationType":
                    builder.put("opus.spanOperationType", value);
                    break;
                case "operationIdentifier":
                    builder.put("opus.operationIdentifier", value);
                    break;
                case "processingIdentifier":
                    builder.put("opus.processingIdentifier", value);
                    processingId = value;
                    break;
                case "moduleName":
                    builder.put("opus.moduleName", value);
                    break;
                case "applicationName":
                    builder.put("opus.applicationName", value);
                    break;
                case "applicationId":
                    builder.put("opus.applicationId", value);
                    break;
                case "manifestId":
                    builder.put("opus.manifestId", value);
                    break;
                case "ownerId":
                    builder.put("opus.ownerId", value);
                    break;
                case "contextualOwnerId":
                    builder.put("opus.contextualOwnerId", value);
                    break;
                case "licensePlate":
                    builder.put("opus.licensePlate", value);
                    processingId = value;
                    break;
                case "eventTopic":
                    builder.put("opus.eventTopic", value);
                    break;
                case "targetEventPrefix":
                    builder.put("opus.targetEventPrefix", value);
                    break;
                default:
                    builder.put(name, value);
                    break;
            }
        }
        return Pair.of(builder.build(), processingId);
    }

    private void logTraceParentAndState(Iterable<Map.Entry<String, String>> headers, String operation) {
        headers.forEach(entry -> {
            if ("traceparent".equals(entry.getKey())) {
                if (logger.isDebugEnabled()) {
                    logger.debug(formatLog(RECEIVE_REQ_METHOD_NAME, operation,
                            "Detected trace parent: " + entry.getValue()));
                }
            } else if ("tracestate".equals(entry.getKey())) {
                if (logger.isDebugEnabled()) {
                    logger.debug(formatLog(RECEIVE_REQ_METHOD_NAME, operation,
                            "Detected trace state: " + entry.getValue()));
                }
            }
        });
    }
}
