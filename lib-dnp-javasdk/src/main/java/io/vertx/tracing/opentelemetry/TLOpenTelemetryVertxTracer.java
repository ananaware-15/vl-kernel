package io.vertx.tracing.opentelemetry;

import com.tracelink.dnp.sdk.tracing.LocalOTelContextMap;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.utils.functional.Try;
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
import io.vertx.core.impl.ContextInternal;
import io.vertx.core.impl.VertxThread;
import io.vertx.core.impl.logging.Logger;
import io.vertx.core.spi.tracing.SpanKind;
import io.vertx.core.spi.tracing.TagExtractor;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.core.tracing.TracingPolicy;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

/**
 * Custom implementation of <code>VertxTracer</code> for greater ease of use and injection of logging, etc.
 * Primarily based on <code>io.vertx.tracing.opentelemetry.OpenTelemetryTracer</code>.
 */
public class TLOpenTelemetryVertxTracer implements VertxTracer<TLOperation, TLOperation> {

    private static final TextMapGetter<Iterable<Map.Entry<String, String>>> GETTER = new HeadersPropagatorGetter();
    private static final TextMapSetter<BiConsumer<String, String>> SETTER = new HeadersPropagatorSetter();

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

    @Override
    public <R> TLOperation receiveRequest(
            final Context context,
            final SpanKind kind,
            final TracingPolicy policy,
            final R request,
            final String operation,
            final Iterable<Map.Entry<String, String>> headers,
            final TagExtractor<R> tagExtractor) {

        // TODO Set logs to debug instead of info
        logger.info(formatLog(operation, "Receiving request..."));
        checkThread(operation);

        if (TracingPolicy.IGNORE.equals(policy)) {
            logger.info(formatLog(operation, "Tracing policy is set to IGNORE, not creating span."));
            return null;
        }

        if (request instanceof OperationInformation) {
            logger.info(formatLog(operation, "Operation is Opus-generated, continuing with span creation..."));
        } else {
            logger.info(formatLog(operation, "Operation is not Opus-generated, not creating span."));
            return null;
        }

        io.opentelemetry.context.Context otelCtx;
        if ((otelCtx = TLVertxContextStorageProvider.TLVertxContextStorage.INSTANCE.current()) == null) {
            otelCtx = io.opentelemetry.context.Context.root();
        }

        headers.forEach(entry -> {
            if ("traceparent".equals(entry.getKey())) {
                logger.info(formatLog(operation, "Detected trace parent: " + entry.getValue()));
            } else if ("tracestate".equals(entry.getKey())) {
                logger.info(formatLog(operation, "Detected trace state: " + entry.getValue()));
            } else {
                logger.info(formatLog(operation,
                        "Detected header: " + entry.getKey() + ":" + entry.getValue()));
            }
        });

        logger.info(formatLog(operation, "Extracting OTel context..."));
        otelCtx = propagators.getTextMapPropagator().extract(otelCtx, headers, GETTER);

        // If no span, and policy is PROPAGATE, then don't create the span
        if (Span.fromContextOrNull(otelCtx) == null && TracingPolicy.PROPAGATE.equals(policy)) {
            logger.info(formatLog(operation, "Parent not detected, not creating span."));
            // return null; TODO uncomment, we are proceeding here for easy testing
        }

        io.opentelemetry.api.trace.SpanKind spanKind = SpanKind.RPC.equals(kind)
                ? io.opentelemetry.api.trace.SpanKind.SERVER
                : io.opentelemetry.api.trace.SpanKind.CONSUMER;

        SpanBuilder spanBuilder = tracer
                .spanBuilder(operation)
                .setParent(otelCtx)
                .setSpanKind(spanKind);

        // TODO EXPERIMENTAL, revert LocalOTelContextMap stuff if it doesn't work
        logger.info(formatLog(operation, "Creating span..."));
        Pair<Span, String> spanAndProcessingId = reportTagsAndStart(spanBuilder, request, tagExtractor, false);
        logger.info(formatLog(operation, "[RRQ] Processing ID: " + spanAndProcessingId.getRight()));
        Span span = spanAndProcessingId.getLeft();

        logger.info(formatLog(operation, "Creating scope..."));
//        Scope scope = TLVertxContextStorageProvider.TLVertxContextStorage.INSTANCE
//                .attach(context, span.storeInContext(otelCtx));
        otelCtx = span.storeInContext(otelCtx);
        Scope scope = TLVertxContextStorageProvider.TLVertxContextStorage.INSTANCE.attach(context, otelCtx);
        LocalOTelContextMap.put(spanAndProcessingId.getRight(), otelCtx);

        logger.info(formatLog(operation, "Processed request receipt."));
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
            logger.info(formatLog("SRS", "[SRS] Processing ID: " + processingId));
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

        // TODO Set logs to debug instead of info
        logger.info(formatLog(operation, "Sending request..."));
        checkThread(operation);

        if (TracingPolicy.IGNORE.equals(policy) || request == null) {
            logger.info(formatLog(operation, "Tracing policy is set to IGNORE, not creating span."));
            return null;
        }

        if (request instanceof OperationInformation) {
            logger.info(formatLog(operation, "Operation is Opus-generated, continuing with span creation..."));
        } else {
            logger.info(formatLog(operation, "Operation is not Opus-generated, not creating span."));
            return null;
        }

        Pair<Attributes, String> attributesAndProcessingId = processTags(request, tagExtractor, true);
        logger.info(formatLog(operation, "[SRQ] Processing ID: " + attributesAndProcessingId.getRight()));

        //ContextInternal contextInternal = (ContextInternal) context;
        io.opentelemetry.context.Context otelCtx =
                LocalOTelContextMap.get(attributesAndProcessingId.getRight());
                //contextInternal.getLocal(TLVertxContextStorageProvider.ACTIVE_CONTEXT);
                //TLVertxContextStorageProvider.TLVertxContextStorage.INSTANCE.current();

        if (otelCtx == null) {
            if (!TracingPolicy.ALWAYS.equals(policy)) {
                logger.info(formatLog(operation,
                        "OTel context is null and tracing policy is not ALWAYS, not creating span."));
                // return null; TODO uncomment, we are proceeding here for easy testing
            }
            otelCtx = io.opentelemetry.context.Context.root();
        }

        io.opentelemetry.api.trace.SpanKind spanKind = SpanKind.RPC.equals(kind)
                ? io.opentelemetry.api.trace.SpanKind.CLIENT
                : io.opentelemetry.api.trace.SpanKind.PRODUCER;

        SpanBuilder spanBuilder = tracer.spanBuilder(operation)
                .setParent(otelCtx)
                .setSpanKind(spanKind);

        logger.info(formatLog(operation, "Creating span..."));
        Span span = startSpan(spanBuilder, attributesAndProcessingId.getLeft(), attributesAndProcessingId.getRight())
                .getLeft();

        logger.info(formatLog(operation, "Injecting trace headers into OTel context..."));
        otelCtx = otelCtx.with(span);
        propagators.getTextMapPropagator().inject(otelCtx, headers, SETTER);

        logger.info(formatLog(operation, "Processed request sending."));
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

    /**
     * TODO remove, using this for debugging
     */
    private void checkThread(String operation) {
        Thread thread = Thread.currentThread();
        if (thread instanceof VertxThread) {
            logger.info(formatLog(operation, "Thread IS instance of vertx thread."));
        } else {
            logger.info(formatLog(operation, "Thread is NOT instance of vertx thread."));
//            VertxImpl.ContextDispatch current = VertxImpl.nonVertxContextDispatch.get();
//            if (current != null) {
//                return current.context;
//            }
        }
    }

    private static String formatLog(String operationName, String logString) {
        return String.format("TLOpenTelemetryVertxTracer: [%s] %s", operationName, logString);
    }

    // tags need to be set before start, otherwise any sampler registered won't have access to it
    private <T> Pair<Span, String> reportTagsAndStart(SpanBuilder span,
                                                      T obj,
                                                      TagExtractor<T> tagExtractor,
                                                      boolean client) {
        Pair<Attributes, String> attributesAndProcessingId = processTags(obj, tagExtractor, client);
        return startSpan(span, attributesAndProcessingId.getLeft(), attributesAndProcessingId.getRight());
    }

    private static Pair<Span, String> startSpan(SpanBuilder span, Attributes attributes, String processingId) {
        span.setAllAttributes(attributes);
        return Pair.of(span.startSpan(), processingId);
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
}
