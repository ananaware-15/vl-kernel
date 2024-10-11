package io.vertx.tracing.opentelemetry;

import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessEventOperationInformation;
import com.tracelink.dnp.utils.DnpUtils;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.ContextKey;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import io.vertx.core.Context;
import io.vertx.core.MultiMap;
import io.vertx.core.impl.logging.Logger;
import io.vertx.core.spi.tracing.SpanKind;
import io.vertx.core.tracing.TracingPolicy;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;

import java.util.Map;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TLOpenTelemetryVertxTracerTest {

    private Iterable<Map.Entry<String, String>> vertxHeaders;

    @Mock
    private Span mockedSpan;

    @Before
    public void beforeEach() {
        vertxHeaders = MultiMap.caseInsensitiveMultiMap();
    }

    @Test
    public void testReceiveRequest_Success() {
        OpenTelemetry mockedOpenTelemetry = mockOpenTelemetry();
        Logger mockedVertxLogger = mock(Logger.class);
        TLOpenTelemetryVertxTracer tracer = new TLOpenTelemetryVertxTracer(mockedOpenTelemetry, mockedVertxLogger);

        Context mockedVertxContext = mock(Context.class);
        ProcessEventOperationInformation operationInfo = buildProcessEventOperationInfo();

        TLOperation operation = tracer.receiveRequest(
                mockedVertxContext, SpanKind.RPC, TracingPolicy.PROPAGATE,
                operationInfo, operationInfo.getOperationIdentifier(),
                operationInfo.getVertxHeaders(),
                new TLOpenTelemetryClientVertxImpl.ProcessEventOperationTagExtractor());

        assertThat(operation.span(), is(mockedSpan));
    }

    private OpenTelemetry mockOpenTelemetry() {
        // Mock context propagator
        io.opentelemetry.context.Context mockedOtelCtx = mock(io.opentelemetry.context.Context.class);
        Span mockedParentSpan = mock(Span.class);
        when(mockedOtelCtx.get(any(ContextKey.class))).thenReturn(mockedParentSpan);

        TextMapPropagator mockedTextMapPropagator = mock(TextMapPropagator.class);
        when(mockedTextMapPropagator.extract(
                any(io.opentelemetry.context.Context.class), any(Iterable.class), any(TextMapGetter.class)))
                .thenReturn(mockedOtelCtx);

        ContextPropagators mockedCtxPropagators = mock(ContextPropagators.class);
        when(mockedCtxPropagators.getTextMapPropagator()).thenReturn(mockedTextMapPropagator);

        // Mock span builder and tracer
        SpanBuilder mockedSpanBuilder = mock(SpanBuilder.class);
        when(mockedSpanBuilder.setParent(any(io.opentelemetry.context.Context.class)))
                .thenReturn(mockedSpanBuilder);
        when(mockedSpanBuilder.setSpanKind(any(io.opentelemetry.api.trace.SpanKind.class)))
                .thenReturn(mockedSpanBuilder);
        when(mockedSpanBuilder.setAllAttributes(any(Attributes.class))).thenReturn(mockedSpanBuilder);

        mockedSpan = mock(Span.class);
        when(mockedSpan.storeInContext(any(io.opentelemetry.context.Context.class))).thenReturn(mockedOtelCtx);
        when(mockedSpanBuilder.startSpan()).thenReturn(mockedSpan);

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
                .withLicensePlate("z7Yui0")
                .withVertxHeaders(vertxHeaders);
    }
}