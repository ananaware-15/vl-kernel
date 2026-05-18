package io.vertx.tracing.opentelemetry;

import com.tracelink.dnp.adminutils.tracing.LocalOTelContextMap;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.InternalOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessEventOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.SendEventOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.utils.DnpUtils;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.ContextKey;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import io.opentelemetry.context.propagation.TextMapSetter;
import io.vertx.core.Context;
import io.vertx.core.MultiMap;
import io.vertx.core.eventbus.impl.MessageImpl;
import io.vertx.core.impl.logging.Logger;
import io.vertx.core.spi.tracing.SpanKind;
import io.vertx.core.spi.tracing.TagExtractor;
import io.vertx.core.tracing.TracingPolicy;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@SuppressWarnings("unchecked")
public class TLOpenTelemetryVertxTracerTest {

    private Iterable<Map.Entry<String, String>> vertxHeaders;

    @Mock
    private io.opentelemetry.context.Context mockedOtelCtx;
    @Mock
    private SpanBuilder mockedSpanBuilder;
    @Mock
    private Span mockedSpan;
    @Mock
    private ContextPropagators mockedCtxPropagators;
    @Mock
    private TextMapPropagator mockedTextMapPropagator;

    @Before
    public void beforeEach() {
        vertxHeaders = MultiMap.caseInsensitiveMultiMap();
    }

    @Test
    public void testReceiveRequestSuccess() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        Context mockedVertxContext = mock(Context.class);
        ProcessEventOperationInformation operationInfo = buildProcessEventOperationInfo();

        TLOperation operation = tracer.receiveRequest(
                mockedVertxContext, SpanKind.RPC, TracingPolicy.PROPAGATE,
                operationInfo, operationInfo.getOperationIdentifier(),
                operationInfo.getVertxHeaders(),
                new TLOpenTelemetryClientVertxImpl.ProcessEventOperationTagExtractor());

        assertThat(operation, notNullValue());
        assertThat(operation.span(), is(mockedSpan));
        assertThat(operation.scope(), notNullValue());

        verify(mockedCtxPropagators).getTextMapPropagator();

        ArgumentCaptor<io.opentelemetry.context.Context> otelContextCaptor =
                ArgumentCaptor.forClass(io.opentelemetry.context.Context.class);
        ArgumentCaptor<Iterable> vertxHeadersCaptor = ArgumentCaptor.forClass(Iterable.class);
        verify(mockedTextMapPropagator)
                .extract(otelContextCaptor.capture(), vertxHeadersCaptor.capture(), any(TextMapGetter.class));
        assertThat(otelContextCaptor.getValue(), notNullValue());

        verify(mockedSpanBuilder).startSpan();
        assertThat(LocalOTelContextMap.get(operationInfo.getLicensePlate()), notNullValue());
    }

    @Test
    public void testReceiveRequestFailure_TracingPolicySetToIgnore() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        Context mockedVertxContext = mock(Context.class);
        ProcessEventOperationInformation operationInfo = buildProcessEventOperationInfo();

        TLOperation operation = tracer.receiveRequest(
                mockedVertxContext, SpanKind.RPC, TracingPolicy.IGNORE,
                operationInfo, operationInfo.getOperationIdentifier(),
                operationInfo.getVertxHeaders(),
                new TLOpenTelemetryClientVertxImpl.ProcessEventOperationTagExtractor());

        assertNull(operation);
    }

    @Test
    public void testReceiveRequestFailure_RequestNotOpusGenerated() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        Context mockedVertxContext = mock(Context.class);
        ProcessEventOperationInformation operationInfo = buildProcessEventOperationInfo();

        TLOperation operation = tracer.receiveRequest(
                mockedVertxContext, SpanKind.RPC, TracingPolicy.PROPAGATE,
                mock(MessageImpl.class), "foo",
                operationInfo.getVertxHeaders(), mock(TagExtractor.class));

        assertNull(operation);
    }

    @Test
    public void testReceiveRequestFailure_NotPartOfExistingSpan() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(false);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        Context mockedVertxContext = mock(Context.class);
        ProcessEventOperationInformation operationInfo = buildProcessEventOperationInfo();

        TLOperation operation = tracer.receiveRequest(
                mockedVertxContext, SpanKind.RPC, TracingPolicy.PROPAGATE,
                operationInfo, operationInfo.getOperationIdentifier(),
                operationInfo.getVertxHeaders(),
                new TLOpenTelemetryClientVertxImpl.ProcessEventOperationTagExtractor());

        assertNull(operation);
    }

    @Test
    public void testReceiveRequestSuccess_NoParentSpan_WhenTracingPolicyAlways() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(false);
        Logger mockedVertxLogger = mock(Logger.class);
        when(mockedVertxLogger.isDebugEnabled()).thenReturn(true);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        Context mockedVertxContext = mock(Context.class);
        ProcessEventOperationInformation operationInfo = buildProcessEventOperationInfo();
        ((MultiMap) vertxHeaders).add("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00");
        ((MultiMap) vertxHeaders).add("tracestate", "rojo=00f067aa0ba902b7");

        TLOperation operation = tracer.receiveRequest(
                mockedVertxContext, SpanKind.MESSAGING, TracingPolicy.ALWAYS,
                operationInfo, operationInfo.getOperationIdentifier(),
                operationInfo.getVertxHeaders(),
                new TLOpenTelemetryClientVertxImpl.ProcessEventOperationTagExtractor());

        assertThat(operation, notNullValue());
        assertThat(operation.span(), is(mockedSpan));
        assertThat(operation.scope(), notNullValue());

        verify(mockedSpanBuilder).setSpanKind(io.opentelemetry.api.trace.SpanKind.CONSUMER);
        verify(mockedSpanBuilder).startSpan();
        assertThat(LocalOTelContextMap.get(operationInfo.getLicensePlate()), notNullValue());
    }

    @Test
    public void testSendResponseSuccess() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        Context mockedVertxContext = mock(Context.class);
        ProcessEventOperationInformation operationInfo = buildProcessEventOperationInfo();
        TLOperation operation = createTLOperation();

        // Prior to sending response, set value in local map to ensure it is removed
        LocalOTelContextMap.put(operationInfo.getLicensePlate(), mock(io.opentelemetry.context.Context.class));

        tracer.sendResponse(mockedVertxContext, operationInfo, operation, null,
                new TLOpenTelemetryClientVertxImpl.ProcessEventOperationTagExtractor());

        verify(mockedSpan).end();
        assertNull(LocalOTelContextMap.get(operationInfo.getLicensePlate()));
    }

    @Test
    public void testSendResponseNoOp_WhenOperationNull() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        tracer.sendResponse(mock(Context.class), buildProcessEventOperationInfo(), null, null,
                new TLOpenTelemetryClientVertxImpl.ProcessEventOperationTagExtractor());

        verifyNoInteractions(mockedSpan);
    }

    @Test
    public void testSendResponseSuccess_ResponseContainsException() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        Context mockedVertxContext = mock(Context.class);
        ProcessEventOperationInformation operationInfo = buildProcessEventOperationInfo();
        TLOperation operation = createTLOperation();
        Throwable failure = new BadRequestException("Request is very bad.");

        // Prior to sending response, set value in local map to ensure it is removed
        LocalOTelContextMap.put(operationInfo.getLicensePlate(), mock(io.opentelemetry.context.Context.class));

        tracer.sendResponse(mockedVertxContext, operationInfo, operation, failure,
                new TLOpenTelemetryClientVertxImpl.ProcessEventOperationTagExtractor());

        verify(mockedSpan).end();

        ArgumentCaptor<Throwable> failureCaptor = ArgumentCaptor.forClass(Throwable.class);
        verify(mockedSpan).recordException(failureCaptor.capture());
        assertThat(failureCaptor.getValue(), is(failure));

        assertNull(LocalOTelContextMap.get(operationInfo.getLicensePlate()));
    }

    @Test
    public void testSendRequestSuccess() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        Context mockedVertxContext = mock(Context.class);
        SendEventOperationInformation operationInfo = buildSendEventOperationInfo();

        // Prior to sending request, set OTel context in local map to ensure span is generated
        LocalOTelContextMap.put(operationInfo.getLicensePlate(), mockedOtelCtx);

        Map<String, String> headerTarget = new HashMap<>();
        TLOperation operation = tracer.sendRequest(
                mockedVertxContext, SpanKind.RPC, TracingPolicy.PROPAGATE,
                operationInfo, operationInfo.getOperationIdentifier(),
                headerTarget::put,
                new TLOpenTelemetryClientVertxImpl.SendEventOperationTagExtractor());

        assertThat(operation, notNullValue());
        assertThat(operation.span(), is(mockedSpan));
        assertThat(operation.scope(), notNullValue());
        verify(mockedSpanBuilder).startSpan();
    }

    @Test
    public void testSendRequestFailure_TracingPolicySetToIgnore() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        Context mockedVertxContext = mock(Context.class);
        SendEventOperationInformation operationInfo = buildSendEventOperationInfo();

        Map<String, String> headerTarget = new HashMap<>();
        TLOperation operation = tracer.sendRequest(
                mockedVertxContext, SpanKind.RPC, TracingPolicy.IGNORE,
                operationInfo, operationInfo.getOperationIdentifier(),
                headerTarget::put,
                new TLOpenTelemetryClientVertxImpl.SendEventOperationTagExtractor());

        assertNull(operation);
    }

    @Test
    public void testSendRequestFailure_RequestNotOpusGenerated() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        Context mockedVertxContext = mock(Context.class);

        Map<String, String> headerTarget = new HashMap<>();
        TLOperation operation = tracer.sendRequest(
                mockedVertxContext, SpanKind.RPC, TracingPolicy.PROPAGATE, mock(MessageImpl.class),
                "foo", headerTarget::put, mock(TagExtractor.class));

        assertNull(operation);
    }

    @Test
    public void testSendRequestFailure_NoExistingOTelContext() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        Context mockedVertxContext = mock(Context.class);
        SendEventOperationInformation operationInfo = buildSendEventOperationInfo();

        // Explicitly do not set a value in the local context map prior to sending the request
        Map<String, String> headerTarget = new HashMap<>();
        TLOperation operation = tracer.sendRequest(
                mockedVertxContext, SpanKind.RPC, TracingPolicy.PROPAGATE,
                operationInfo, operationInfo.getOperationIdentifier(),
                headerTarget::put,
                new TLOpenTelemetryClientVertxImpl.SendEventOperationTagExtractor());

        assertNull(operation);
    }

    @Test
    public void testSendRequestSuccess_NoExistingOTelContext_WhenTracingPolicyAlways() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        when(mockedVertxLogger.isDebugEnabled()).thenReturn(true);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        Context mockedVertxContext = mock(Context.class);
        SendEventOperationInformation operationInfo = buildSendEventOperationInfo();

        Map<String, String> headerTarget = new HashMap<>();
        TLOperation operation = tracer.sendRequest(
                mockedVertxContext, SpanKind.MESSAGING, TracingPolicy.ALWAYS,
                operationInfo, operationInfo.getOperationIdentifier(),
                headerTarget::put,
                new TLOpenTelemetryClientVertxImpl.SendEventOperationTagExtractor());

        assertThat(operation, notNullValue());
        assertThat(operation.span(), is(mockedSpan));
        verify(mockedSpanBuilder).setSpanKind(io.opentelemetry.api.trace.SpanKind.PRODUCER);
        verify(mockedTextMapPropagator).inject(any(io.opentelemetry.context.Context.class), any(), any(TextMapSetter.class));
    }

    @Test
    public void testSendRequestFailure_RequestIsNull() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        TLOperation operation = tracer.sendRequest(
                mock(Context.class), SpanKind.RPC, TracingPolicy.PROPAGATE,
                null, "operation", (key, value) -> { },
                mock(TagExtractor.class));

        assertNull(operation);
    }

    @Test
    public void testReceiveResponseSuccess() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        Context mockedVertxContext = mock(Context.class);
        ProcessEventOperationInformation operationInfo = buildProcessEventOperationInfo();
        TLOperation operation = createTLOperation();

        // Prior to sending response, set value in local map to ensure it is removed
        LocalOTelContextMap.put(operationInfo.getLicensePlate(), mock(io.opentelemetry.context.Context.class));

        tracer.receiveResponse(mockedVertxContext, operationInfo, operation, null,
                new TLOpenTelemetryClientVertxImpl.ProcessEventOperationTagExtractor());

        verify(mockedSpan).end();
    }

    @Test
    public void testReceiveResponseSuccess_ResponseContainsException() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        Context mockedVertxContext = mock(Context.class);
        ProcessEventOperationInformation operationInfo = buildProcessEventOperationInfo();
        TLOperation operation = createTLOperation();
        Throwable failure = new BadRequestException("Request is very bad.");

        tracer.receiveResponse(mockedVertxContext, operationInfo, operation, failure,
                new TLOpenTelemetryClientVertxImpl.ProcessEventOperationTagExtractor());

        verify(mockedSpan).end();

        ArgumentCaptor<Throwable> failureCaptor = ArgumentCaptor.forClass(Throwable.class);
        verify(mockedSpan).recordException(failureCaptor.capture());
        assertThat(failureCaptor.getValue(), is(failure));

        assertNull(LocalOTelContextMap.get(operationInfo.getLicensePlate()));
    }

    @Test
    public void testReceiveResponseNoOp_WhenOperationNull() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        tracer.receiveResponse(mock(Context.class), buildProcessEventOperationInfo(), null, null,
                new TLOpenTelemetryClientVertxImpl.ProcessEventOperationTagExtractor());

        verifyNoInteractions(mockedSpan);
    }

    @Test
    public void testInitiateInternalSpanSuccess() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        InternalOperationInformation operationInfo = buildInternalOperationInfo(null);

        // Prior to sending request, set OTel context in local map to ensure span is generated
        LocalOTelContextMap.put(operationInfo.getLicensePlate(), mockedOtelCtx);

        TLOperation operation = tracer.initiateInternalSpan(
                TracingPolicy.PROPAGATE, operationInfo, operationInfo.getOperationIdentifier(),
                new TLOpenTelemetryClientVertxImpl.InternalOperationTagExtractor());

        assertThat(operation, notNullValue());
        assertThat(operation.span(), is(mockedSpan));
        assertThat(operation.scope(), notNullValue());

        verify(mockedSpanBuilder).startSpan();
        assertThat(LocalOTelContextMap.get(operationInfo.getLicensePlate()), notNullValue());
    }

    @Test
    public void testInitiateInternalSpanFailure_TracingPolicySetToIgnore() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        InternalOperationInformation operationInfo = buildInternalOperationInfo(null);

        // Prior to sending request, set OTel context in local map to ensure span is generated
        LocalOTelContextMap.put(operationInfo.getLicensePlate(), mockedOtelCtx);

        TLOperation operation = tracer.initiateInternalSpan(
                TracingPolicy.IGNORE, operationInfo, operationInfo.getOperationIdentifier(),
                new TLOpenTelemetryClientVertxImpl.InternalOperationTagExtractor());

        assertNull(operation);
    }

    @Test
    public void testInitiateInternalSpanFailure_RequestNotOpusGenerated() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        InternalOperationInformation operationInfo = buildInternalOperationInfo(null);

        // Prior to sending request, set OTel context in local map to ensure span is generated
        LocalOTelContextMap.put(operationInfo.getLicensePlate(), mockedOtelCtx);

        TLOperation operation = tracer.initiateInternalSpan(
                TracingPolicy.PROPAGATE, mock(MessageImpl.class), operationInfo.getOperationIdentifier(),
                mock(TagExtractor.class));

        assertNull(operation);
    }

    @Test
    public void testInitiateInternalSpanFailure_NoExistingOTelContext() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        InternalOperationInformation operationInfo = buildInternalOperationInfo(null);

        // Explicitly do not set a value in the local context map prior to sending the request
        TLOperation operation = tracer.initiateInternalSpan(
                TracingPolicy.PROPAGATE, operationInfo, operationInfo.getOperationIdentifier(),
                new TLOpenTelemetryClientVertxImpl.InternalOperationTagExtractor());

        assertNull(operation);
    }

    @Test
    public void testInitiateInternalSpanSuccess_NoExistingOTelContext_WhenTracingPolicyAlways() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        when(mockedVertxLogger.isDebugEnabled()).thenReturn(true);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        InternalOperationInformation operationInfo = buildInternalOperationInfo(null);

        TLOperation operation = tracer.initiateInternalSpan(
                TracingPolicy.ALWAYS, operationInfo, operationInfo.getOperationIdentifier(),
                new TLOpenTelemetryClientVertxImpl.InternalOperationTagExtractor());

        assertThat(operation, notNullValue());
        assertThat(operation.span(), is(mockedSpan));
        assertThat(LocalOTelContextMap.get(operationInfo.getLicensePlate()), notNullValue());
        verify(mockedSpanBuilder).setSpanKind(io.opentelemetry.api.trace.SpanKind.INTERNAL);
    }

    @Test
    public void testEndInternalSpanSuccess() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        InternalOperationInformation operationInfo = buildInternalOperationInfo(null);
        TLOperation operation = createTLOperation();

        // Prior to sending response, set value in local map to ensure it is removed
        LocalOTelContextMap.put(operationInfo.getLicensePlate(), mock(io.opentelemetry.context.Context.class));

        tracer.endInternalSpan(operationInfo, operation, null,
                new TLOpenTelemetryClientVertxImpl.InternalOperationTagExtractor());

        verify(mockedSpan).end();
    }

    @Test
    public void testEndInternalSpanSuccess_WithException() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        InternalOperationInformation operationInfo = buildInternalOperationInfo(null);
        TLOperation operation = createTLOperation();
        Throwable failure = new BadRequestException("Failed miserably.");

        // Prior to sending response, set value in local map to ensure it is removed
        LocalOTelContextMap.put(operationInfo.getLicensePlate(), mock(io.opentelemetry.context.Context.class));

        tracer.endInternalSpan(operationInfo, operation, failure,
                new TLOpenTelemetryClientVertxImpl.InternalOperationTagExtractor());

        verify(mockedSpan).end();

        ArgumentCaptor<Throwable> failureCaptor = ArgumentCaptor.forClass(Throwable.class);
        verify(mockedSpan).recordException(failureCaptor.capture());
        assertThat(failureCaptor.getValue(), is(failure));
    }

    @Test
    public void testEndInternalSpanNoOp_WhenOperationNull() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry(true);
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        tracer.endInternalSpan(buildInternalOperationInfo(null), null, null,
                new TLOpenTelemetryClientVertxImpl.InternalOperationTagExtractor());

        verifyNoInteractions(mockedSpan);
    }

    private OpenTelemetry mockOpenTelemetry(boolean partOfExistingSpan) {
        // Mock context propagator
        mockedOtelCtx = mock(io.opentelemetry.context.Context.class);
        Span mockedParentSpan = mock(Span.class);

        if (partOfExistingSpan) {
            when(mockedOtelCtx.get(any(ContextKey.class))).thenReturn(mockedParentSpan);
        }

        mockedTextMapPropagator = mock(TextMapPropagator.class);
        when(mockedTextMapPropagator.extract(
                any(io.opentelemetry.context.Context.class), any(Iterable.class), any(TextMapGetter.class)))
                .thenReturn(mockedOtelCtx);

        mockedCtxPropagators = mock(ContextPropagators.class);
        when(mockedCtxPropagators.getTextMapPropagator()).thenReturn(mockedTextMapPropagator);

        // Mock span builder and tracer
        mockedSpanBuilder = mock(SpanBuilder.class);
        when(mockedSpanBuilder.setParent(any(io.opentelemetry.context.Context.class)))
                .thenReturn(mockedSpanBuilder);
        when(mockedSpanBuilder.setSpanKind(any(io.opentelemetry.api.trace.SpanKind.class)))
                .thenReturn(mockedSpanBuilder);
        when(mockedSpanBuilder.setAllAttributes(any(Attributes.class))).thenReturn(mockedSpanBuilder);

        mockedSpan = mock(Span.class);
        when(mockedSpan.storeInContext(any(io.opentelemetry.context.Context.class))).thenReturn(mockedOtelCtx);
        when(mockedSpanBuilder.startSpan()).thenReturn(mockedSpan);
        when(mockedOtelCtx.with(any(Span.class))).thenReturn(mockedOtelCtx);

        Tracer mockedTracer = mock(Tracer.class);
        when(mockedTracer.spanBuilder(any(String.class))).thenReturn(mockedSpanBuilder);

        // Mock OpenTelemetry instance
        OpenTelemetry mockedOpenTelemetry = mock(OpenTelemetry.class);
        when(mockedOpenTelemetry.getPropagators()).thenReturn(mockedCtxPropagators);
        when(mockedOpenTelemetry.getTracer(any(String.class))).thenReturn(mockedTracer);
        return mockedOpenTelemetry;
    }

    private ProcessEventOperationInformation buildProcessEventOperationInfo() {
        return new ProcessEventOperationInformation()
                .withOperationIdentifier("environment-manager:modify-deploymentInformation:v1")
                .withSpanOperationType(OperationInformation.SpanOperationType.PROCESS_EVENT)
                .withDeploymentId(DnpUtils.uuid())
                .withApplicationId(DnpUtils.uuid())
                .withLicensePlate(RandomStringUtils.randomAlphanumeric(6))
                .withVertxHeaders(vertxHeaders);
    }

    private SendEventOperationInformation buildSendEventOperationInfo() {
        return new SendEventOperationInformation()
                .withOperationIdentifier("environment-manager:modify-deploymentInformation:v1")
                .withSpanOperationType(OperationInformation.SpanOperationType.SEND_EVENT)
                .withDeploymentId(DnpUtils.uuid())
                .withApplicationId(DnpUtils.uuid())
                .withLicensePlate(RandomStringUtils.randomAlphanumeric(6))
                .withVertxHeaders(vertxHeaders);
    }

    private InternalOperationInformation buildInternalOperationInfo(Map<String, String> customAttributes) {
        return new InternalOperationInformation()
                .withOperationIdentifier("Query Post Processing")
                .withSpanOperationType(OperationInformation.SpanOperationType.INTERNAL)
                .withDeploymentId(DnpUtils.uuid())
                .withApplicationId(DnpUtils.uuid())
                .withLicensePlate(RandomStringUtils.randomAlphanumeric(6))
                .withCustomAttributes(customAttributes);
    }

    private TLOperation createTLOperation() {
        mockedSpan = mock(Span.class);
        Scope mockedScope = mock(Scope.class);
        return new TLOperation(mockedSpan, mockedScope);
    }
}
