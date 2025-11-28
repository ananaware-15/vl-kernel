package com.tracelink.dnp.sdk.tracing.impl;

import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessEventOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.SendEventOperationInformation;
import com.tracelink.dnp.utils.DnpUtils;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;
import io.vertx.core.Context;
import io.vertx.core.MultiMap;
import io.vertx.core.impl.ContextInternal;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.spi.tracing.SpanKind;
import io.vertx.core.spi.tracing.TagExtractor;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.core.tracing.TracingPolicy;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import java.util.Map;
import java.util.function.BiConsumer;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SuppressWarnings("unchecked")
public class TLOpenTelemetryClientVertxImplTest {

    private Iterable<Map.Entry<String, String>> vertxHeaders;
    private ArgumentCaptor<Context> vertxContextCaptor;
    private ArgumentCaptor<SpanKind> spanKindCaptor;
    private ArgumentCaptor<TracingPolicy> tracingPolicyCaptor;
    private ArgumentCaptor<ProcessEventOperationInformation> processEventOpInfoCaptor;
    private ArgumentCaptor<SendEventOperationInformation> sendEventOpInfoCaptor;
    private ArgumentCaptor<String> operationIdCaptor;
    private ArgumentCaptor<Iterable<Map.Entry<String, String>>> vertxHeadersCaptor;
    private ArgumentCaptor<TLOperation> operationCaptor;
    private ArgumentCaptor<Throwable> failureCaptor;

    @Mock
    private VertxTracer mockedVertxTracer;
    @Mock
    private ContextInternal mockedVertxContext;

    private static final String SPAN_FAILURE_MESSAGE = "Failed to create span.";

    @Before
    public void beforeEach() {
        vertxHeaders = MultiMap.caseInsensitiveMultiMap();
        vertxContextCaptor = ArgumentCaptor.forClass(Context.class);
        spanKindCaptor = ArgumentCaptor.forClass(SpanKind.class);
        tracingPolicyCaptor = ArgumentCaptor.forClass(TracingPolicy.class);
        processEventOpInfoCaptor = ArgumentCaptor.forClass(ProcessEventOperationInformation.class);
        sendEventOpInfoCaptor = ArgumentCaptor.forClass(SendEventOperationInformation.class);
        operationIdCaptor = ArgumentCaptor.forClass(String.class);
        vertxHeadersCaptor = ArgumentCaptor.forClass(Iterable.class);
        operationCaptor = ArgumentCaptor.forClass(TLOperation.class);
        failureCaptor = ArgumentCaptor.forClass(Throwable.class);
    }

    @Test
    public void testReceiveRequest_Success() {
        Vertx mockedVertx = mockVertxForTracing(true);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        ProcessEventOperationInformation operationInformation = buildProcessEventOperationInfo();
        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.receiveRequest(operationInformation, TracingPolicy.PROPAGATE)
                .onSuccess(op -> {
                    assertThat(op, notNullValue());
                    verifyReceiveRequestArguments(operationInformation);
                })
                .onFailure(ex -> fail("Receive Request operation failed."));
    }

    @Test
    public void testReceiveRequest_Failure() {
        Vertx mockedVertx = mockVertxForTracing(false);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        ProcessEventOperationInformation operationInformation = buildProcessEventOperationInfo();
        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.receiveRequest(operationInformation, TracingPolicy.PROPAGATE)
                .onSuccess(op -> fail("Receive Request operation incorrectly succeeded."))
                .onFailure(ex -> {
                    assertThat(ex.getMessage(), is(SPAN_FAILURE_MESSAGE));
                    verifyReceiveRequestArguments(operationInformation);
                });
    }

    @Test
    public void testSendResponse_Success() {
        Vertx mockedVertx = mockVertxForTracing(true);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        ProcessEventOperationInformation operationInformation = buildProcessEventOperationInfo();
        TLOperation operation = createTLOperation();
        Throwable failure = new BadRequestException("Request is very bad.");

        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.sendResponse(operation, operationInformation, failure)
                .onSuccess(() -> verifySendResponseArguments(operationInformation, operation, failure))
                .onFailure(ex -> fail("Send Response operation failed."));
    }

    @Test
    public void testSendResponse_Failure() {
        Vertx mockedVertx = mockVertxForTracing(false);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        ProcessEventOperationInformation operationInformation = buildProcessEventOperationInfo();
        TLOperation operation = createTLOperation();
        Throwable failure = new BadRequestException("Request is very bad.");

        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.sendResponse(operation, operationInformation, failure)
                .onSuccess(op -> fail("Send Response operation incorrectly succeeded."))
                .onFailure(ex -> {
                    assertThat(ex.getMessage(), is(SPAN_FAILURE_MESSAGE));
                    verifySendResponseArguments(operationInformation, operation, failure);
                });
    }

    @Test
    public void testSendRequest_Success() {
        Vertx mockedVertx = mockVertxForTracing(true);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        SendEventOperationInformation operationInformation = buildSendEventOperationInfo();
        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.sendRequest(operationInformation, TracingPolicy.PROPAGATE)
                .onSuccess(op -> {
                    assertThat(op, notNullValue());
                    verifySendRequestArguments(operationInformation);
                })
                .onFailure(ex -> fail("Send Request operation failed."));
    }

    @Test
    public void testSendRequest_Failure() {
        Vertx mockedVertx = mockVertxForTracing(false);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        SendEventOperationInformation operationInformation = buildSendEventOperationInfo();
        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.sendRequest(operationInformation, TracingPolicy.PROPAGATE)
                .onSuccess(op -> fail("Send Request operation incorrectly succeeded."))
                .onFailure(ex -> {
                    assertThat(ex.getMessage(), is(SPAN_FAILURE_MESSAGE));
                    verifySendRequestArguments(operationInformation);
                });
    }

    @Test
    public void testReceiveResponse_Success() {
        Vertx mockedVertx = mockVertxForTracing(true);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        SendEventOperationInformation operationInformation = buildSendEventOperationInfo();
        TLOperation operation = createTLOperation();
        Throwable failure = new BadRequestException("Request is very bad.");

        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.receiveResponse(operation, operationInformation, failure)
                .onSuccess(() -> verifyReceiveResponseArguments(operationInformation, operation, failure))
                .onFailure(ex -> fail("Receive Response operation failed."));
    }

    @Test
    public void testReceiveResponse_Failure() {
        Vertx mockedVertx = mockVertxForTracing(false);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        SendEventOperationInformation operationInformation = buildSendEventOperationInfo();
        TLOperation operation = createTLOperation();
        Throwable failure = new BadRequestException("Request is very bad.");

        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.receiveResponse(operation, operationInformation, failure)
                .onSuccess(() -> fail("Send Request operation incorrectly succeeded."))
                .onFailure(ex -> {
                    assertThat(ex.getMessage(), is(SPAN_FAILURE_MESSAGE));
                    verifyReceiveResponseArguments(operationInformation, operation, failure);
                });
    }

    private Vertx mockVertxForTracing(boolean success) {
        mockedVertxTracer = mock(VertxTracer.class);
        if (success) {
            when(mockedVertxTracer.receiveRequest(
                    any(Context.class), any(SpanKind.class),
                    any(TracingPolicy.class), any(ProcessEventOperationInformation.class),
                    any(String.class), any(Iterable.class), any(TagExtractor.class)))
                    .thenReturn(createTLOperation());
            when(mockedVertxTracer.sendRequest(
                    any(Context.class), any(SpanKind.class),
                    any(TracingPolicy.class), any(SendEventOperationInformation.class),
                    any(String.class), any(BiConsumer.class), any(TagExtractor.class)))
                    .thenReturn(createTLOperation());
        } else {
            when(mockedVertxTracer.receiveRequest(
                    any(Context.class), any(SpanKind.class),
                    any(TracingPolicy.class), any(ProcessEventOperationInformation.class),
                    any(String.class), any(Iterable.class), any(TagExtractor.class)))
                    .thenThrow(new RuntimeException(SPAN_FAILURE_MESSAGE));
            doThrow(new RuntimeException(SPAN_FAILURE_MESSAGE))
                    .when(mockedVertxTracer)
                    .sendResponse(any(Context.class), any(ProcessEventOperationInformation.class),
                            any(TLOperation.class), any(Throwable.class), any(TagExtractor.class));
            when(mockedVertxTracer.sendRequest(
                    any(Context.class), any(SpanKind.class),
                    any(TracingPolicy.class), any(SendEventOperationInformation.class),
                    any(String.class), any(BiConsumer.class), any(TagExtractor.class)))
                    .thenThrow(new RuntimeException(SPAN_FAILURE_MESSAGE));
            doThrow(new RuntimeException(SPAN_FAILURE_MESSAGE))
                    .when(mockedVertxTracer)
                    .receiveResponse(any(Context.class), any(SendEventOperationInformation.class),
                            any(TLOperation.class), any(Throwable.class), any(TagExtractor.class));
        }

        VertxInternal mockedVertx = mock(VertxInternal.class);
        when(mockedVertx.tracer()).thenReturn(mockedVertxTracer);

        mockedVertxContext = mock(ContextInternal.class);
        when(mockedVertx.getOrCreateContext()).thenReturn(mockedVertxContext);

        Vertx mockedRxVertx = mock(Vertx.class);
        when(mockedRxVertx.getDelegate()).thenReturn(mockedVertx);
        return mockedRxVertx;
    }

    private ProcessEventOperationInformation buildProcessEventOperationInfo() {
        return new ProcessEventOperationInformation()
                .withOperationIdentifier("environment-manager:modify-deploymentInformation:v1")
                .withSpanOperationType(OperationInformation.SpanOperationType.PROCESS_EVENT)
                .withDeploymentId(DnpUtils.uuid())
                .withApplicationId(DnpUtils.uuid())
                .withLicensePlate("z7Yui0")
                .withVertxHeaders(vertxHeaders);
    }

    private SendEventOperationInformation buildSendEventOperationInfo() {
        return new SendEventOperationInformation()
                .withOperationIdentifier("environment-manager:modify-deploymentInformation:v1")
                .withSpanOperationType(OperationInformation.SpanOperationType.SEND_EVENT)
                .withDeploymentId(DnpUtils.uuid())
                .withApplicationId(DnpUtils.uuid())
                .withLicensePlate("z7Yui0")
                .withVertxHeaders(vertxHeaders);
    }

    private TLOperation createTLOperation() {
        Span mockedSpan = mock(Span.class);
        Scope mockedScope = mock(Scope.class);
        return new TLOperation(mockedSpan, mockedScope);
    }

    private void verifyReceiveRequestArguments(ProcessEventOperationInformation operationInformation) {
        verify(mockedVertxTracer, times(1))
                .receiveRequest(vertxContextCaptor.capture(), spanKindCaptor.capture(),
                        tracingPolicyCaptor.capture(), processEventOpInfoCaptor.capture(),
                        operationIdCaptor.capture(), vertxHeadersCaptor.capture(),
                        any(TagExtractor.class));

        assertThat(vertxContextCaptor.getValue(), is(mockedVertxContext));
        assertThat(spanKindCaptor.getValue(), is(SpanKind.RPC));
        assertThat(tracingPolicyCaptor.getValue(), is(TracingPolicy.PROPAGATE));
        assertThat(processEventOpInfoCaptor.getValue(), is(operationInformation));
        assertThat(operationIdCaptor.getValue(), is(operationInformation.getOperationIdentifier()));
        assertThat(vertxHeadersCaptor.getValue(), is(operationInformation.getVertxHeaders()));
    }

    private void verifySendResponseArguments(ProcessEventOperationInformation operationInformation,
                                             TLOperation operation,
                                             Throwable failure) {
        verify(mockedVertxTracer, times(1))
                .sendResponse(vertxContextCaptor.capture(), processEventOpInfoCaptor.capture(),
                        operationCaptor.capture(), failureCaptor.capture(), any(TagExtractor.class));

        assertThat(vertxContextCaptor.getValue(), is(mockedVertxContext));
        assertThat(processEventOpInfoCaptor.getValue(), is(operationInformation));
        assertThat(operationCaptor.getValue(), is(operation));
        assertThat(failureCaptor.getValue(), is(failure));
    }

    private void verifySendRequestArguments(SendEventOperationInformation operationInformation) {
        verify(mockedVertxTracer, times(1))
                .sendRequest(vertxContextCaptor.capture(), spanKindCaptor.capture(),
                        tracingPolicyCaptor.capture(), sendEventOpInfoCaptor.capture(),
                        operationIdCaptor.capture(), any(BiConsumer.class),
                        any(TagExtractor.class));

        assertThat(vertxContextCaptor.getValue(), is(mockedVertxContext));
        assertThat(spanKindCaptor.getValue(), is(SpanKind.RPC));
        assertThat(tracingPolicyCaptor.getValue(), is(TracingPolicy.PROPAGATE));
        assertThat(sendEventOpInfoCaptor.getValue(), is(operationInformation));
        assertThat(operationIdCaptor.getValue(), is(operationInformation.getOperationIdentifier()));
    }

    private void verifyReceiveResponseArguments(SendEventOperationInformation operationInformation,
                                                TLOperation operation,
                                                Throwable failure) {
        verify(mockedVertxTracer, times(1))
                .receiveResponse(vertxContextCaptor.capture(), sendEventOpInfoCaptor.capture(),
                        operationCaptor.capture(), failureCaptor.capture(), any(TagExtractor.class));

        assertThat(vertxContextCaptor.getValue(), is(mockedVertxContext));
        assertThat(sendEventOpInfoCaptor.getValue(), is(operationInformation));
        assertThat(operationCaptor.getValue(), is(operation));
        assertThat(failureCaptor.getValue(), is(failure));
    }
}