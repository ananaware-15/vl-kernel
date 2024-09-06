package com.tracelink.dnp.sdk.tracing.impl;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.tracing.TLOpenTelemetryClient;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessEventOperationInformation;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.spi.tracing.SpanKind;
import io.vertx.core.spi.tracing.TagExtractor;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.core.tracing.TracingPolicy;
import io.vertx.reactivex.core.Vertx;
import io.vertx.tracing.opentelemetry.TLOperation;

public class TLOpenTelemetryClientVertxImpl implements TLOpenTelemetryClient {

    private final Vertx vertx;
    private final VertxTracer<TLOperation, TLOperation> tracer;
    private final ContextLogger logger;

    private static final ProcessEventOperationTagExtractor PROCESS_EVENT_TAG_EXTRACTOR_INSTANCE
            = new ProcessEventOperationTagExtractor();

    /**
     * Create a TLOpenTelemetryClientVertxImpl.
     *
     * @param vertx  - Vert.x instance
     * @param logger - context logger
     */
    @SuppressWarnings("unchecked")
    public TLOpenTelemetryClientVertxImpl(Vertx vertx, ContextLogger logger) {
        this.vertx = vertx;
        this.tracer = ((VertxInternal) vertx.getDelegate()).tracer();
        this.logger = logger;
    }

    /**
     * Notify OpenTelemetry via Vert.x that a request has been received and is being processed.
     * Under the hood, this triggers the creation of a Span in OpenTelemetry.
     *
     * @param operationInformation - the Process Event operation info
     * @return Try containing an object (TLOperation) representing the operation
     */
    public Try<TLOperation> receiveRequest(ProcessEventOperationInformation operationInformation) {
        return Try.of(() ->
                tracer.receiveRequest(
                        ((VertxInternal) vertx).getContext(),
                        SpanKind.RPC,
                        TracingPolicy.PROPAGATE,
                        operationInformation,
                        operationInformation.getOperationIdentifier(),
                        operationInformation.getHeaders().entrySet(),
                        PROCESS_EVENT_TAG_EXTRACTOR_INSTANCE))
                .onFailure(ex -> logger.error("Failed to initiate span", ex));
    }

    /**
     * Notify OpenTelemetry via Vert.x that a previously received request has been processed, thus ending the span.
     * If the event processing failed, the exception can be passed in to be included in the span.
     *
     * @param operation             - the operation object, previously returned by <code>receiveRequest()</code>,
     *                                containing the span
     * @param operationInformation  - the Process Event operation info
     * @param failure               - optional throwable if the operation failed
     * @return Try containing the success value of the operation
     */
    public Try<Void> sendResponse(TLOperation operation,
                                  ProcessEventOperationInformation operationInformation,
                                  Throwable failure) {
        return Try.run(() ->
            tracer.sendResponse(
                    ((VertxInternal) vertx).getContext(),
                    operationInformation,
                    operation,
                    failure,
                    PROCESS_EVENT_TAG_EXTRACTOR_INSTANCE))
                .onFailure(ex -> logger.error("Failed to end span", ex));
    }

    /**
     * Process Event Operation custom tag extractor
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
