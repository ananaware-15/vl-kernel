package com.tracelink.dnp.sdk.tracing.impl;

import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.sdk.tracing.TLOpenTelemetryClient;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.DispatchMemoOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.InternalOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessEventOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessMemoOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.SendEventOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.MultiMap;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.spi.tracing.SpanKind;
import io.vertx.core.spi.tracing.TagExtractor;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.core.tracing.TracingPolicy;
import io.vertx.reactivex.core.Vertx;
import io.vertx.tracing.opentelemetry.TLOpenTelemetryVertxTracer;
import org.apache.commons.lang3.StringUtils;

import java.util.HashMap;

import static org.apache.commons.lang3.StringUtils.isEmpty;

public class TLOpenTelemetryClientVertxImpl implements TLOpenTelemetryClient {

    private static final ProcessEventOperationTagExtractor PROCESS_EVENT_TAG_EXTRACTOR_INSTANCE
            = new ProcessEventOperationTagExtractor();
    private static final SendEventOperationTagExtractor SEND_EVENT_TAG_EXTRACTOR_INSTANCE
            = new SendEventOperationTagExtractor();
    private static final DispatchMemoOperationTagExtractor DISPATCH_MEMO_TAG_EXTRACTOR_INSTANCE
            = new DispatchMemoOperationTagExtractor();
    private static final ProcessMemoOperationTagExtractor PROCESS_MEMO_TAG_EXTRACTOR_INSTANCE
            = new ProcessMemoOperationTagExtractor();
    private static final InternalOperationTagExtractor INTERNAL_TAG_EXTRACTOR_INSTANCE
            = new InternalOperationTagExtractor();
    private static final ProcessMessageOperationTagExtractor PROCESS_MESSAGE_TAG_EXTRACTOR_INSTANCE
            = new ProcessMessageOperationTagExtractor();

    private static final String HEADER_TRACE_PARENT = "traceparent";
    private static final String HEADER_TRACE_STATE = "tracestate";

    private final Vertx vertx;
    private final VertxTracer<TLOperation, TLOperation> tracer;
    private final ContextLogger logger;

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
     * Initiate a new span around internal code via OpenTelemetry.
     *
     * @param operationInformation - the Internal operation info
     * @param tracingPolicy        - the Tracing Policy
     * @return Try containing an object (TLOperation) representing the operation
     */
    public Try<TLOperation> initiateInternalSpan(InternalOperationInformation operationInformation,
                                                 TracingPolicy tracingPolicy) {
        if (tracer != null) {
            logger.debug(formatLog("Initiating internal span...", operationInformation));
            var tracerImpl = (TLOpenTelemetryVertxTracer) tracer;
            return Try.of(() ->
                            tracerImpl.initiateInternalSpan(
                                    tracingPolicy,
                                    operationInformation,
                                    operationInformation.getOperationIdentifier(),
                                    INTERNAL_TAG_EXTRACTOR_INSTANCE))
                    .onFailure(ex -> logger.warn(
                            formatLog("Failed to initiate internal span", operationInformation), ex));
        } else {
            logger.warn(formatLog("Tracer is null, not initiating span.", operationInformation));
            return Try.success(null);
        }
    }

    /**
     * End a span around internal code via OpenTelemetry.
     *
     * @param operation            - object containing reference to span
     * @param operationInformation - the Internal operation info
     * @param failure              - operation failure to be recorded in the span, if the internal code failed
     * @return Try containing the success value of the operation
     */
    public Try<Void> endInternalSpan(TLOperation operation,
                                     InternalOperationInformation operationInformation,
                                     Throwable failure) {
        if (tracer != null) {
            logger.debug(formatLog("Ending internal span...", operationInformation));
            var tracerImpl = (TLOpenTelemetryVertxTracer) tracer;
            return Try.run(() ->
                            tracerImpl.endInternalSpan(
                                    operationInformation,
                                    operation,
                                    failure,
                                    INTERNAL_TAG_EXTRACTOR_INSTANCE))
                    .onFailure(ex -> logger.warn(
                            formatLog("Failed to end internal span", operationInformation), ex));
        } else {
            logger.warn(formatLog("Tracer is null, not ending span.", operationInformation));
            return Try.success(null);
        }
    }

    /**
     * Notify OpenTelemetry via Vert.x that a request has been received and is being processed.
     * Under the hood, this triggers the creation of a Span in OpenTelemetry.
     *
     * @param operationInformation - the Process Event operation info
     * @param tracingPolicy        - the Tracing Policy
     * @return Try containing an object (TLOperation) representing the operation
     */
    public Try<TLOperation> receiveRequest(ProcessEventOperationInformation operationInformation,
                                           TracingPolicy tracingPolicy) {
        if (tracer != null) {
            logger.debug(formatLog("Receiving request...", operationInformation));
            return Try.of(() ->
                            tracer.receiveRequest(
                                    vertx.getDelegate().getOrCreateContext(),
                                    SpanKind.RPC,
                                    tracingPolicy,
                                    operationInformation,
                                    operationInformation.getOperationIdentifier(),
                                    operationInformation.getVertxHeaders(),
                                    PROCESS_EVENT_TAG_EXTRACTOR_INSTANCE))
                    .onFailure(ex -> logger.warn(
                            formatLog("Failed to initiate span for event processing", operationInformation), ex));
        } else {
            logger.warn(formatLog("Tracer is null, not initiating span.", operationInformation));
            return Try.success(null);
        }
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
        if (tracer != null) {
            logger.debug(formatLog("Sending response...", operationInformation));
            return Try.run(() ->
                            tracer.sendResponse(
                                    vertx.getDelegate().getOrCreateContext(),
                                    operationInformation,
                                    operation,
                                    failure,
                                    PROCESS_EVENT_TAG_EXTRACTOR_INSTANCE))
                    .onFailure(ex -> logger.warn(
                            formatLog("Failed to end span for event processing", operationInformation), ex));
        } else {
            logger.warn(formatLog("Tracer is null, not ending span.", operationInformation));
            return Try.success(null);
        }
    }

    /**
     * Notify OpenTelemetry via Vert.x that a request has been sent and is being processed.
     *
     * @param operationInformation - the Send Event operation info
     * @param tracingPolicy        - the Tracing Policy
     * @return Try containing an object (TLOperation) representing the operation
     */
    public Try<TLOperation> sendRequest(SendEventOperationInformation operationInformation,
                                        TracingPolicy tracingPolicy) {
        if (tracer != null) {
            logger.debug(formatLog("Sending request...", operationInformation));
            MultiMap headers = (MultiMap) operationInformation.getVertxHeaders();
            return Try.of(() ->
                            tracer.sendRequest(
                                    vertx.getDelegate().getOrCreateContext(),
                                    SpanKind.RPC,
                                    tracingPolicy,
                                    operationInformation,
                                    operationInformation.getOperationIdentifier(),
                                    headers::set,
                                    SEND_EVENT_TAG_EXTRACTOR_INSTANCE))
                    .onFailure(ex -> logger.warn(
                            formatLog("Failed to initiate span for event sending", operationInformation), ex));
        } else {
            logger.warn(formatLog("Tracer is null, not initiating span.", operationInformation));
            return Try.success(null);
        }
    }

    /**
     * Notify OpenTelemetry via Vert.x that a response has been returned for a previously sent request,
     * thus ending the span. If the event processing failed, the exception can be passed in to be included in the span.
     *
     * @param operation             - the operation object, previously returned by <code>receiveRequest()</code>,
     *                                containing the span
     * @param operationInformation  - the Process Event operation info
     * @param failure               - optional throwable if the operation failed
     * @return Try containing the success value of the operation
     */
    public Try<Void> receiveResponse(TLOperation operation,
                                     SendEventOperationInformation operationInformation,
                                     Throwable failure) {
        if (tracer != null) {
            logger.debug(formatLog("Receiving response...", operationInformation));
            return Try.run(() ->
                            tracer.receiveResponse(
                                    vertx.getDelegate().getOrCreateContext(),
                                    operationInformation,
                                    operation,
                                    failure,
                                    SEND_EVENT_TAG_EXTRACTOR_INSTANCE))
                    .onFailure(ex -> logger.warn(
                            formatLog("Failed to end span for event processing", operationInformation), ex));
        } else {
            logger.warn(formatLog("Tracer is null, not ending span.", operationInformation));
            return Try.success(null);
        }
    }

    /**
     * Notify OpenTelemetry via Vert.x that a memo is being dispatched.
     *
     * @param operationInformation - the Dispatch Memo operation info
     * @param tracingPolicy        - the Tracing Policy
     * @return Try containing an object (TLOperation) representing the operation
     */
    public Try<TLOperation> dispatchMemo(DispatchMemoOperationInformation operationInformation,
                                         TracingPolicy tracingPolicy) {
        if (tracer != null) {
            logger.debug(formatLog("Dispatching memo...", operationInformation));
            TLJsonObject headers = operationInformation.getOutgoingHeaders();
            return Try.of(() ->
                            tracer.sendRequest(
                                    vertx.getDelegate().getOrCreateContext(),
                                    SpanKind.MESSAGING,
                                    tracingPolicy,
                                    operationInformation,
                                    operationInformation.getOperationIdentifier(),
                                    headers::put,
                                    DISPATCH_MEMO_TAG_EXTRACTOR_INSTANCE))
                    .onFailure(ex -> logger.warn(
                            formatLog("Failed to initiate span for memo dispatch", operationInformation), ex));
        } else {
            logger.warn(formatLog("Tracer is null, not initiating span.", operationInformation));
            return Try.success(null);
        }
    }

    /**
     * Notify OpenTelemetry via Vert.x that a memo has been dispatched, thus ending the span.
     * If the memo processing failed, the exception can be passed in to be included in the span.
     *
     * @param operation             - the operation object, previously returned by <code>dispatchMemo()</code>,
     *                                containing the span
     * @param operationInformation  - the Dispatch Memo operation info
     * @param failure               - optional throwable if the operation failed
     * @return Try containing the success value of the operation
     */
    public Try<Void> endMemoDispatch(TLOperation operation,
                                     DispatchMemoOperationInformation operationInformation,
                                     Throwable failure) {
        if (tracer != null) {
            logger.debug(formatLog("Ending memo dispatch...", operationInformation));
            return Try.run(() ->
                            tracer.receiveResponse(
                                    vertx.getDelegate().getOrCreateContext(),
                                    operationInformation,
                                    operation,
                                    failure,
                                    DISPATCH_MEMO_TAG_EXTRACTOR_INSTANCE))
                    .onFailure(ex -> logger.warn(
                            formatLog("Failed to end span for ending memo dispatch", operationInformation), ex));
        } else {
            logger.warn(formatLog("Tracer is null, not ending span.", operationInformation));
            return Try.success(null);
        }
    }

    /**
     * Notify OpenTelemetry via Vert.x that a memo has been received and is being processed.
     * Under the hood, this triggers the creation of a Span in OpenTelemetry.
     *
     * @param operationInformation - the Process Memo operation info
     * @param tracingPolicy        - the Tracing Policy
     * @return Try containing an object (TLOperation) representing the operation
     */
    public Try<TLOperation> processMemo(ProcessMemoOperationInformation operationInformation,
                                        TracingPolicy tracingPolicy) {
        if (tracer != null) {
            logger.debug(formatLog("Processing memo...", operationInformation));

            var headers = operationInformation.getInternalRequestHeaders();
            var tracingHeaders = new HashMap<String, String>();

            tracingHeaders.put(HEADER_TRACE_PARENT, headers.getTraceparent());
            tracingHeaders.put(HEADER_TRACE_STATE, headers.getTracestate());

            return Try.of(() ->
                            tracer.receiveRequest(
                                    vertx.getDelegate().getOrCreateContext(),
                                    SpanKind.RPC,
                                    tracingPolicy,
                                    operationInformation,
                                    operationInformation.getOperationIdentifier(),
                                    tracingHeaders.entrySet(),
                                    PROCESS_MEMO_TAG_EXTRACTOR_INSTANCE))
                    .onFailure(ex -> logger.warn(
                            formatLog("Failed to initiate span for memo processing", operationInformation), ex));
        } else {
            logger.warn(formatLog("Tracer is null, not initiating span.", operationInformation));
            return Try.success(null);
        }
    }

    /**
     * Notify OpenTelemetry via Vert.x that a memo has been processed, thus ending the span.
     * If the memo processing failed, the exception can be passed in to be included in the span.
     *
     * @param operation             - the operation object, previously returned by <code>processMemo()</code>,
     *                                containing the span
     * @param operationInformation  - the Process Memo operation info
     * @param failure               - optional throwable if the operation failed
     * @return Try containing the success value of the operation
     */
    public Try<Void> endMemoProcessing(TLOperation operation,
                                       ProcessMemoOperationInformation operationInformation,
                                       Throwable failure) {
        if (tracer != null) {
            logger.debug(formatLog("Sending response...", operationInformation));
            return Try.run(() ->
                            tracer.sendResponse(
                                    vertx.getDelegate().getOrCreateContext(),
                                    operationInformation,
                                    operation,
                                    failure,
                                    PROCESS_MEMO_TAG_EXTRACTOR_INSTANCE))
                    .onFailure(ex -> logger.warn(
                            formatLog("Failed to end span for memo processing", operationInformation), ex));
        } else {
            logger.warn(formatLog("Tracer is null, not ending span.", operationInformation));
            return Try.success(null);
        }
    }

    /**
     * Notify OpenTelemetry via Vert.x that an MPF message has been sent.
     *
     * @param operationInformation - the Process Message operation info
     * @param tracingPolicy        - the Tracing Policy
     * @return Try containing an object (TLOperation) representing the operation
     */
    public Try<TLOperation> sendMessage(TraceMessageOperationInformation operationInformation,
                                        TracingPolicy tracingPolicy) {
        if (tracer != null) {
            //TODO rohan to use debug logs
            logger.info(formatLog("Sending trace for MPF message: " + operationInformation.getMessageType(),
                    operationInformation));
            var headers = operationInformation.getInternalRequestHeaders();

            logger.info(formatLog(String.format("TL-96095: Headers in sendMessage BEFORE injection"
                            + "- traceparent: %s, tracestate: %s",
                    headers != null ? headers.getTraceparent() : "null",
                    headers != null ? headers.getTracestate() : "null"), operationInformation));
            return Try.of(() ->
                            tracer.sendRequest(
                                    vertx.getDelegate().getOrCreateContext(),
                                    SpanKind.MESSAGING,
                                    tracingPolicy,
                                    operationInformation,
                                    operationInformation.getOperationIdentifier(),
                                    (key, value) -> {
                                        if (headers != null) {
                                            if (HEADER_TRACE_PARENT.equals(key)) {
                                                    //&& isEmpty(headers.getTraceparent())) {
                                                headers.setTraceparent(value);
                                            }
                                            if (HEADER_TRACE_STATE.equals(key)) {
                                                    //&& isEmpty(headers.getTracestate())) {
                                                headers.setTracestate(value);
                                            }
                                        }
                                    },
                                    PROCESS_MESSAGE_TAG_EXTRACTOR_INSTANCE))
                    .onSuccess(op -> {
                        logger.info(formatLog("Successfully created PRODUCER span.", operationInformation));
                        if (headers != null) {
                            logger.info(formatLog(String.format("TL-96095: Headers in sendMessage AFTER injection"
                                            + "- traceparent: %s, tracestate: %s",
                                    headers.getTraceparent(), headers.getTracestate()), operationInformation));
                        }
                    })
                    .onFailure(ex -> logger.warn(
                            formatLog("Failed to initiate span for sending message: "
                                    + ex.getMessage(), operationInformation), ex));
        } else {
            logger.warn(formatLog("Tracer is null, not initiating span.", operationInformation));
            return Try.success(null);
        }
    }

    /**
     * Notify OpenTelemetry via Vert.x that an MPF message has been sent, thus ending the span.
     *
     * @param operation             - the operation object containing the span
     * @param operationInformation  - the Process Message operation info
     * @param failure               - optional throwable if the operation failed
     * @return Try containing the success value of the operation
     */
    public Try<Void> endMessageSending(TLOperation operation,
                                          TraceMessageOperationInformation operationInformation,
                                          Throwable failure) {
        if (tracer != null) {
            logger.debug(formatLog("Ending MPF message sending...", operationInformation));
            return Try.run(() ->
                            tracer.receiveResponse(
                                    vertx.getDelegate().getOrCreateContext(),
                                    operationInformation,
                                    operation,
                                    failure,
                                    PROCESS_MESSAGE_TAG_EXTRACTOR_INSTANCE))
                    .onFailure(ex -> logger.warn(
                            formatLog("Failed to end span for message sending", operationInformation), ex));
        } else {
            logger.warn(formatLog("Tracer is null, not ending span.", operationInformation));
            return Try.success(null);
        }
    }

    /**
     * Notify OpenTelemetry via Vert.x that an MPF message has been received and is being processed.
     * Under the hood, this extracts context from headers and creates a Span.
     *
     * @param operationInformation - the Process Message operation info
     * @param tracingPolicy        - the Tracing Policy
     * @return Try containing an object (TLOperation) representing the operation
     */
    public Try<TLOperation> processMessage(TraceMessageOperationInformation operationInformation,
                                           TracingPolicy tracingPolicy) {
        if (tracer != null) {
            logger.debug(formatLog("Processing MPF message...", operationInformation));
            var headers = operationInformation.getInternalRequestHeaders();
            var tracingHeaders = new HashMap<String, String>();
            if (headers != null && headers.getTraceparent() != null) {
                tracingHeaders.put(HEADER_TRACE_PARENT, headers.getTraceparent());
                tracingHeaders.put(HEADER_TRACE_STATE, headers.getTracestate());
                // Added Logger for OTEL Header context from MFP headers
                logger.info(formatLog(String.format("Extracted OTEL context from "
                                + "MPF headers - traceparent: %s, tracestate: %s",
                        headers.getTraceparent(), headers.getTracestate()), operationInformation));
            } else {
                logger.info(formatLog("No Headers found: ", operationInformation));
            }

            return Try.of(() ->
                            tracer.receiveRequest(
                                    vertx.getDelegate().getOrCreateContext(),
                                    SpanKind.MESSAGING,
                                    tracingPolicy,
                                    operationInformation,
                                    operationInformation.getOperationIdentifier(),
                                    tracingHeaders.entrySet(),
                                    PROCESS_MESSAGE_TAG_EXTRACTOR_INSTANCE))
                    .onSuccess(op -> {
                        // Swaraj: Overwrite the incoming message's headers with the new CONSUMER span context
                        /*if (headers != null && op != null && op.span() != null) {
                            var spanContext = op.span().getSpanContext();
                            if (spanContext.isValid()) {
                                String newTraceParent = String.format("00-%s-%s-%s",spanContext.getTraceId(),
                                        spanContext.getSpanId(),spanContext.getTraceFlags().asHex());
                                headers.setTraceparent(newTraceParent);
                                logger.info(formatLog("TL-96095: Updated incoming headers with "
                                        + "active CONSUMER traceparent: " + newTraceParent, operationInformation));
                            }
                        }
                         */
                    })
                    .onFailure(ex -> logger.warn(
                            formatLog("Failed to initiate span for message processing", operationInformation), ex));
        } else {
            logger.warn(formatLog("Tracer is null, not initiating span.", operationInformation));
            return Try.success(null);
        }
    }

    /**
     * Notify OpenTelemetry via Vert.x that an MPF message has been processed, thus ending the span.
     *
     * @param operation             - the operation object containing the span
     * @param operationInformation  - the Process Message operation info
     * @param failure               - optional throwable if the operation failed
     * @return Try containing the success value of the operation
     */
    public Try<Void> endMessageProcessing(TLOperation operation,
                                          TraceMessageOperationInformation operationInformation,
                                          Throwable failure) {
        if (tracer != null) {
            logger.debug(formatLog("Ending MPF message processing...", operationInformation));
            return Try.run(() ->
                            tracer.sendResponse(
                                    vertx.getDelegate().getOrCreateContext(),
                                    operationInformation,
                                    operation,
                                    failure,
                                    PROCESS_MESSAGE_TAG_EXTRACTOR_INSTANCE))
                    .onFailure(ex -> logger.warn(
                            formatLog("Failed to end span for message processing", operationInformation), ex));
        } else {
            logger.warn(formatLog("Tracer is null, not ending span.", operationInformation));
            return Try.success(null);
        }
    }

    /**
     * Process Event Operation custom tag extractor
     */
    public static class ProcessEventOperationTagExtractor implements TagExtractor<ProcessEventOperationInformation> {

        @Override
        public int len(ProcessEventOperationInformation operation) {
            return 12;
        }

        @Override
        public String name(ProcessEventOperationInformation operation, int index) {
            switch (index) {
                case 0:
                    return "spanOperationType";
                case 1:
                    return "operationIdentifier";
                case 2:
                    return "processingIdentifier";
                case 3:
                    return "moduleName";
                case 4:
                    return "applicationName";
                case 5:
                    return "applicationId";
                case 6:
                    return "deploymentId";
                case 7:
                    return "manifestId";
                case 8:
                    return "ownerId";
                case 9:
                    return "contextualOwnerId";
                case 10:
                    return "licensePlate";
                case 11:
                    return "eventTopic";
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
                    return operation.getProcessingIdentifier();
                case 3:
                    return operation.getModuleName();
                case 4:
                    return operation.getApplicationName();
                case 5:
                    return operation.getApplicationId();
                case 6:
                    return operation.getDeploymentId();
                case 7:
                    return operation.getManifestId();
                case 8:
                    return operation.getOwnerId();
                case 9:
                    return operation.getContextualOwnerId();
                case 10:
                    return operation.getLicensePlate();
                case 11:
                    return operation.getEventTopic();
                default:
                    throw new IndexOutOfBoundsException("Invalid tag index " + index);
            }
        }
    }

    /**
     * Send Event Operation custom tag extractor
     */
    public static class SendEventOperationTagExtractor implements TagExtractor<SendEventOperationInformation> {

        @Override
        public int len(SendEventOperationInformation operation) {
            return 12;
        }

        @Override
        public String name(SendEventOperationInformation operation, int index) {
            switch (index) {
                case 0:
                    return "spanOperationType";
                case 1:
                    return "operationIdentifier";
                case 2:
                    return "processingIdentifier";
                case 3:
                    return "moduleName";
                case 4:
                    return "applicationName";
                case 5:
                    return "applicationId";
                case 6:
                    return "deploymentId";
                case 7:
                    return "manifestId";
                case 8:
                    return "ownerId";
                case 9:
                    return "contextualOwnerId";
                case 10:
                    return "licensePlate";
                case 11:
                    return "targetEventPrefix";
                default:
                    throw new IndexOutOfBoundsException("Invalid tag index " + index);
            }
        }

        @Override
        public String value(SendEventOperationInformation operation, int index) {
            switch (index) {
                case 0:
                    return operation.getSpanOperationType().toString();
                case 1:
                    return operation.getOperationIdentifier();
                case 2:
                    return operation.getProcessingIdentifier();
                case 3:
                    return operation.getModuleName();
                case 4:
                    return operation.getApplicationName();
                case 5:
                    return operation.getApplicationId();
                case 6:
                    return operation.getDeploymentId();
                case 7:
                    return operation.getManifestId();
                case 8:
                    return operation.getOwnerId();
                case 9:
                    return operation.getContextualOwnerId();
                case 10:
                    return operation.getLicensePlate();
                case 11:
                    return operation.getTargetEventPrefix();
                default:
                    throw new IndexOutOfBoundsException("Invalid tag index " + index);
            }
        }
    }

    /**
     * Dispatch Memo Operation custom tag extractor
     */
    public static class DispatchMemoOperationTagExtractor
            implements TagExtractor<DispatchMemoOperationInformation> {

        @Override
        public int len(DispatchMemoOperationInformation operation) {
            return 12;
        }

        @Override
        public String name(DispatchMemoOperationInformation operation, int index) {
            switch (index) {
                case 0:
                    return "spanOperationType";
                case 1:
                    return "operationIdentifier";
                case 2:
                    return "processingIdentifier";
                case 3:
                    return "moduleName";
                case 4:
                    return "applicationName";
                case 5:
                    return "applicationId";
                case 6:
                    return "deploymentId";
                case 7:
                    return "manifestId";
                case 8:
                    return "ownerId";
                case 9:
                    return "contextualOwnerId";
                case 10:
                    return "licensePlate";
                case 11:
                    return "topic";
                default:
                    throw new IndexOutOfBoundsException("Invalid tag index " + index);
            }
        }

        @Override
        public String value(DispatchMemoOperationInformation operation, int index) {
            switch (index) {
                case 0:
                    return operation.getSpanOperationType().toString();
                case 1:
                    return operation.getOperationIdentifier();
                case 2:
                    return operation.getProcessingIdentifier();
                case 3:
                    return operation.getModuleName();
                case 4:
                    return operation.getApplicationName();
                case 5:
                    return operation.getApplicationId();
                case 6:
                    return operation.getDeploymentId();
                case 7:
                    return operation.getManifestId();
                case 8:
                    return operation.getOwnerId();
                case 9:
                    return operation.getContextualOwnerId();
                case 10:
                    return operation.getLicensePlate();
                case 11:
                    return operation.getTopic();
                default:
                    throw new IndexOutOfBoundsException("Invalid tag index " + index);
            }
        }
    }

    /**
     * Process Memo Operation custom tag extractor
     */
    public static class ProcessMemoOperationTagExtractor
            implements TagExtractor<ProcessMemoOperationInformation> {

        @Override
        public int len(ProcessMemoOperationInformation operation) {
            return 12;
        }

        @Override
        public String name(ProcessMemoOperationInformation operation, int index) {
            switch (index) {
                case 0:
                    return "spanOperationType";
                case 1:
                    return "operationIdentifier";
                case 2:
                    return "processingIdentifier";
                case 3:
                    return "moduleName";
                case 4:
                    return "applicationName";
                case 5:
                    return "applicationId";
                case 6:
                    return "deploymentId";
                case 7:
                    return "manifestId";
                case 8:
                    return "ownerId";
                case 9:
                    return "contextualOwnerId";
                case 10:
                    return "licensePlate";
                case 11:
                    return "topic";
                default:
                    throw new IndexOutOfBoundsException("Invalid tag index " + index);
            }
        }

        @Override
        public String value(ProcessMemoOperationInformation operation, int index) {
            switch (index) {
                case 0:
                    return operation.getSpanOperationType().toString();
                case 1:
                    return operation.getOperationIdentifier();
                case 2:
                    return operation.getProcessingIdentifier();
                case 3:
                    return operation.getModuleName();
                case 4:
                    return operation.getApplicationName();
                case 5:
                    return operation.getApplicationId();
                case 6:
                    return operation.getDeploymentId();
                case 7:
                    return operation.getManifestId();
                case 8:
                    return operation.getOwnerId();
                case 9:
                    return operation.getContextualOwnerId();
                case 10:
                    return operation.getLicensePlate();
                case 11:
                    return operation.getTopic();
                default:
                    throw new IndexOutOfBoundsException("Invalid tag index " + index);
            }
        }
    }

    /**
     * Internal Operation custom tag extractor
     */
    public static class InternalOperationTagExtractor
            implements TagExtractor<InternalOperationInformation> {

        private static final int DEFAULT_LENGTH = 11;

        @Override
        public int len(InternalOperationInformation operation) {
            var customAttributes = operation.getCustomAttributes();
            if (customAttributes != null) {
                return DEFAULT_LENGTH + customAttributes.size();
            } else {
                return DEFAULT_LENGTH;
            }
        }

        @Override
        public String name(InternalOperationInformation operation, int index) {
            switch (index) {
                case 0:
                    return "spanOperationType";
                case 1:
                    return "operationIdentifier";
                case 2:
                    return "processingIdentifier";
                case 3:
                    return "moduleName";
                case 4:
                    return "applicationName";
                case 5:
                    return "applicationId";
                case 6:
                    return "deploymentId";
                case 7:
                    return "manifestId";
                case 8:
                    return "ownerId";
                case 9:
                    return "contextualOwnerId";
                case 10:
                    return "licensePlate";
                default: // check if there is a custom tag, otherwise throw an exception
                    var customAttributes = operation.getCustomAttributes();
                    var entry = customAttributes.get(index - DEFAULT_LENGTH);

                    if (entry != null) {
                        return entry.getKey();
                    } else {
                        throw new IndexOutOfBoundsException("Invalid tag index " + index);
                    }
            }
        }

        @Override
        public String value(InternalOperationInformation operation, int index) {
            switch (index) {
                case 0:
                    var spanOperationType = operation.getSpanOperationType();
                    return spanOperationType == null ? null : operation.getSpanOperationType().toString();
                case 1:
                    return operation.getOperationIdentifier();
                case 2:
                    return operation.getProcessingIdentifier();
                case 3:
                    return operation.getModuleName();
                case 4:
                    return operation.getApplicationName();
                case 5:
                    return operation.getApplicationId();
                case 6:
                    return operation.getDeploymentId();
                case 7:
                    return operation.getManifestId();
                case 8:
                    return operation.getOwnerId();
                case 9:
                    return operation.getContextualOwnerId();
                case 10:
                    return operation.getLicensePlate();
                default: // check if there is a custom tag, otherwise throw an exception
                    var customAttributes = operation.getCustomAttributes();
                    var entry = customAttributes.get(index - DEFAULT_LENGTH);

                    if (entry != null) {
                        return entry.getValue();
                    } else {
                        throw new IndexOutOfBoundsException("Invalid tag index " + index);
                    }
            }
        }
    }

    /**
     * Process Message Operation custom tag extractor
     */
    public static class ProcessMessageOperationTagExtractor
            implements TagExtractor<TraceMessageOperationInformation> {

        @Override
        public int len(TraceMessageOperationInformation operation) {
            return 14;
        }

        @Override
        public String name(TraceMessageOperationInformation operation, int index) {
            switch (index) {
                case 0: return "spanOperationType";
                case 1: return "operationIdentifier";
                case 2: return "processingIdentifier";
                case 3: return "moduleName";
                case 4: return "applicationName";
                case 5: return "applicationId";
                case 6: return "deploymentId";
                case 7: return "manifestId";
                case 8: return "ownerId";
                case 9: return "contextualOwnerId";
                case 10: return "licensePlate";
                case 11: return "messageService";
                case 12: return "messageType";
                case 13: return "msgProcessingIdentifier";
                default: throw new IndexOutOfBoundsException("Invalid tag index " + index);
            }
        }

        @Override
        public String value(TraceMessageOperationInformation operation, int index) {
            switch (index) {
                case 0: return operation.getSpanOperationType() != null
                        ? operation.getSpanOperationType().toString() : "";
                case 1: return operation.getOperationIdentifier() != null
                        ? operation.getOperationIdentifier() : "";
                case 2: return operation.getProcessingIdentifier() != null
                        ? operation.getProcessingIdentifier() : "";
                case 3: return operation.getModuleName() != null
                        ? operation.getModuleName() : "";
                case 4: return operation.getApplicationName() != null
                        ? operation.getApplicationName() : "";
                case 5: return operation.getApplicationId() != null
                        ? operation.getApplicationId() : "";
                case 6: return operation.getDeploymentId() != null
                        ? operation.getDeploymentId() : "";
                case 7: return operation.getManifestId() != null
                        ? operation.getManifestId() : "";
                case 8: return operation.getOwnerId() != null
                        ? operation.getOwnerId() : "";
                case 9: return operation.getContextualOwnerId() != null
                        ? operation.getContextualOwnerId() : "";
                case 10: return operation.getLicensePlate() != null
                        ? operation.getLicensePlate() : "";
                case 11: return operation.getMessageService() != null
                        ? operation.getMessageService() : "";
                case 12: return operation.getMessageType() != null
                        ? operation.getMessageType() : "";
                case 13: return StringUtils.defaultIfEmpty(operation.getMsgProcessingIdentifier(), "");
                default: throw new IndexOutOfBoundsException("Invalid tag index " + index);
            }
        }
    }

    private String formatLog(String log, OperationInformation operationInfo) {
        return String.format("TLOpenTelemetryClientVertxImpl: [OID=%s, LP=%s] %s",
                operationInfo.getOperationIdentifier(),
                operationInfo.getLicensePlate(),
                log);
    }

}
