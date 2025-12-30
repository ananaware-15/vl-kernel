package com.tracelink.dnp.sdk.tracing.impl;

import com.tracelink.dnp.adminutils.tracing.LocalOTelContextMap;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.vertx.core.impl.logging.Logger;
import io.vertx.core.spi.tracing.TagExtractor;
import io.vertx.core.tracing.TracingPolicy;
import org.apache.commons.lang3.tuple.Pair;

import static com.tracelink.dnp.sdk.tracing.utils.TracingUtils.*;

public class TLOpenTelemetryTracer {

    private static final String INITIATE_SPAN_METHOD_NAME = "IIS";

    private final Tracer tracer;
    private final ContextPropagators propagators;
    private final Logger logger;

    /**
     * Create a new TLOpenTelemetryTracer.
     *
     * @param openTelemetry - OpenTelemetry instance
     * @param logger        - context logger
     */
    public TLOpenTelemetryTracer(final OpenTelemetry openTelemetry, Logger logger) {
        this.tracer = openTelemetry.getTracer("io.vertx");
        this.propagators = openTelemetry.getPropagators();
        this.logger = logger;
    }

    /**
     * Initiate a span around internal code.
     *
     * @param policy       - tracing policy
     * @param request      - object containing tags to be passed into span
     * @param operation    - name of operation being traced
     * @param tagExtractor - object containing logic to extract tags from the above object
     * @return Operation object with reference to span
     * @param <R>          - type of object containing tags
     */
    public <R> TLOperation initiateInternalSpan(final TracingPolicy policy,
                                                final R request,
                                                final String operation,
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
}
