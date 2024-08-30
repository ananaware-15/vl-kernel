package com.tracelink.dnp.sdk.tracing.impl;

import com.tracelink.dnp.sdk.tracing.TLOpenTelemetryClient;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessEventOperationInformation;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.spi.tracing.SpanKind;
import io.vertx.core.spi.tracing.TagExtractor;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.core.tracing.TracingPolicy;
import io.vertx.reactivex.core.Vertx;

public class TLOpenTelemetryClientVertxImpl implements TLOpenTelemetryClient {

    private final Vertx vertx;

    private static final ProcessEventOperationTagExtractor PROCESS_EVENT_TAG_EXTRACTOR_INSTANCE
            = new ProcessEventOperationTagExtractor();

    /**
     * Create a TLOpenTelemetryClientVertxImpl.
     *
     * @param vertx - Vert.x instance
     */
    public TLOpenTelemetryClientVertxImpl(Vertx vertx) {
        this.vertx = vertx;
    }

    /**
     * Notify OpenTelemetry via Vert.x that a request has been received and is being processed.
     * Under the hood, this triggers the creation of a Span in OpenTelemetry.
     *
     * @param operation - Process Event Operation
     * @return an object representing the operation
     */
    public Object receiveRequest(ProcessEventOperationInformation operation) {
        VertxTracer tracer = ((VertxInternal) vertx).tracer(); // in example was VertxTracer<Span, Span>...
        return tracer.receiveRequest(
                ((VertxInternal) vertx).getContext(),
                SpanKind.RPC,
                TracingPolicy.PROPAGATE,
                operation,
                operation.getOperationIdentifier(),
                operation.getHeaders().entrySet(),
                PROCESS_EVENT_TAG_EXTRACTOR_INSTANCE);
    }

    /**
     * Forced to do this bc the vertx devs had to try to get all fancy instead of just writing normal code
     */
    static class ProcessEventOperationTagExtractor implements TagExtractor<ProcessEventOperationInformation> {
        @Override
        public int len(ProcessEventOperationInformation operation) {
            return 10;
        }

        @Override
        public String name(ProcessEventOperationInformation operation, int index) {
            switch (index) {
                case 0:
                    return "spanOperationType";
                case 1:
                    return "operationIdentifier";
                case 2:
                    return "moduleName";
                case 3:
                    return "applicationName";
                case 4:
                    return "applicationId";
                case 5:
                    return "manifestId";
                case 6:
                    return "ownerId";
                case 7:
                    return "contextualOwnerId";
                case 8:
                    return "licensePlate";
                case 9:
                    return "eventPrefix";
                default:
                    throw new IndexOutOfBoundsException("Invalid tag index " + index);
            }
        }

        @Override
        public String value(ProcessEventOperationInformation operation, int index) {
            switch (index) {
                case 0:
                    return operation.getSpanOperationType().toString();
                case 1:
                    return operation.getOperationIdentifier();
                case 2:
                    return operation.getModuleName();
                case 3:
                    return operation.getApplicationName();
                case 4:
                    return operation.getApplicationId();
                case 5:
                    return operation.getManifestId();
                case 6:
                    return operation.getOwnerId();
                case 7:
                    return operation.getContextualOwnerId();
                case 8:
                    return operation.getLicensePlate();
                case 9:
                    return operation.getEventPrefix();
                default:
                    throw new IndexOutOfBoundsException("Invalid tag index " + index);
            }
        }
    }
}
