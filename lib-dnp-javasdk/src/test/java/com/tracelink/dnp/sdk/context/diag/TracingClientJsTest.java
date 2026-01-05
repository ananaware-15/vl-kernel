package com.tracelink.dnp.sdk.context.diag;

import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.context.diag.DiagnosticClient;
import com.tracelink.dnp.api.context.diag.TracingClient;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.impl.InternalOperationInformation;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.core.tracing.TracingPolicy;
import org.graalvm.polyglot.PolyglotException;
import org.junit.Test;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.ArgumentMatchers.any;

@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TracingClientJsTest extends JsTestBase {
    private static final String scriptLocation = "src/test/resources/js/context/diag/tracingClientTest.js";
    private static final String OPERATION_NAME = "testOperation";

    private TLOpenTelemetryClientVertxImpl openTelemetryClient;
    private JsTestEntity jsEntity;

    public TracingClientJsTest() {
        super(scriptLocation);
    }

    @Override
    public void beforeEach() throws Exception {
        super.beforeEach();

        openTelemetryClient = Mockito.mock(TLOpenTelemetryClientVertxImpl.class);
        TracingClient tracingClient = new TracingClientImpl(dnpContextBuilder, openTelemetryClient);

        // Use a custom tracing client
        DiagnosticClient diagnosticClient = Mockito.spy(dnpContextJs.diag());
        Mockito.when(diagnosticClient.trace()).thenReturn(tracingClient);
        Mockito.when(dnpContextJs.diag()).thenReturn(diagnosticClient);

        jsEntity = createEntity();
    }

    @Test
    public void testTraceSpanSuccess() {
        ArgumentCaptor<InternalOperationInformation> operationInformationCaptor = ArgumentCaptor.forClass(InternalOperationInformation.class);
        ArgumentCaptor<TracingPolicy> tracingPolicyCaptor = ArgumentCaptor.forClass(TracingPolicy.class);
        TLOperation tlOperation = Mockito.mock(TLOperation.class);
        ArgumentCaptor<TLOperation> operationCaptor = ArgumentCaptor.forClass(TLOperation.class);
        ArgumentCaptor<InternalOperationInformation> infoCaptor = ArgumentCaptor.forClass(InternalOperationInformation.class);
        ArgumentCaptor<Throwable> throwableCaptor = ArgumentCaptor.forClass(Throwable.class);

        Mockito.when(openTelemetryClient.initiateInternalSpan(operationInformationCaptor.capture(), tracingPolicyCaptor.capture()))
                .thenReturn(Try.success(tlOperation));
        Mockito.when(openTelemetryClient.endInternalSpan(operationCaptor.capture(), infoCaptor.capture(), throwableCaptor.capture()))
                .thenReturn(Try.success(null));

        boolean isError = false;
        asyncExecute(isError)
                .flatMap(resp -> JsonObject.fromJson(resp).toSingle())
                .map(resp -> {
                    assertThat(resp.getString("operation"), is(OPERATION_NAME));
                    assertThat(resp.getBoolean("isError"), is(isError));
                    return resp;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        InternalOperationInformation info = operationInformationCaptor.getValue();
        assertThat(info.getOperationIdentifier(), is(OPERATION_NAME));
        var attributes = info.getCustomAttributes();
        assertThat(attributes.size(), is(2));

        String key = attributes.get(0).getKey();
        assertThat(key, is(either(is("operation")).or(is("isError"))));
        if (key.equals("operation")) {
            assertThat(attributes.get(0).getValue(), is(OPERATION_NAME));
        } else {
            assertThat(attributes.get(0).getValue(), is(String.valueOf(isError)));
        }

        key = attributes.get(1).getKey();
        assertThat(key, is(either(is("operation")).or(is("isError"))));
        if (key.equals("operation")) {
            assertThat(attributes.get(1).getValue(), is(OPERATION_NAME));
        } else {
            assertThat(attributes.get(1).getValue(), is(String.valueOf(isError)));
        }
    }

    @Test
    public void testTraceSpanWithErrorSuccess() {
        ArgumentCaptor<InternalOperationInformation> operationInformationCaptor = ArgumentCaptor.forClass(InternalOperationInformation.class);
        ArgumentCaptor<TracingPolicy> tracingPolicyCaptor = ArgumentCaptor.forClass(TracingPolicy.class);
        TLOperation tlOperation = Mockito.mock(TLOperation.class);
        ArgumentCaptor<TLOperation> operationCaptor = ArgumentCaptor.forClass(TLOperation.class);
        ArgumentCaptor<InternalOperationInformation> infoCaptor = ArgumentCaptor.forClass(InternalOperationInformation.class);
        ArgumentCaptor<Throwable> throwableCaptor = ArgumentCaptor.forClass(Throwable.class);

        Mockito.when(openTelemetryClient.initiateInternalSpan(operationInformationCaptor.capture(), tracingPolicyCaptor.capture()))
                .thenReturn(Try.success(tlOperation));
        Mockito.when(openTelemetryClient.endInternalSpan(operationCaptor.capture(), infoCaptor.capture(), throwableCaptor.capture()))
                .thenReturn(Try.success(null));

        boolean isError = true;
        asyncExecute(isError)
                .flatMap(resp -> JsonObject.fromJson(resp).toSingle())
                .map(resp -> {
                    assertThat(resp.getString("operation"), is(OPERATION_NAME));
                    assertThat(resp.getBoolean("isError"), is(isError));
                    return resp;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        Throwable error = throwableCaptor.getValue();
        assertThat(error, is(notNullValue()));
        assertThat(error.getMessage(), is("There was an error during span"));

        InternalOperationInformation info = operationInformationCaptor.getValue();
        assertThat(info.getOperationIdentifier(), is(OPERATION_NAME));
        var attributes = info.getCustomAttributes();
        assertThat(attributes.size(), is(2));

        String key = attributes.get(0).getKey();
        assertThat(key, is(either(is("operation")).or(is("isError"))));
        if (key.equals("operation")) {
            assertThat(attributes.get(0).getValue(), is(OPERATION_NAME));
        } else {
            assertThat(attributes.get(0).getValue(), is(String.valueOf(isError)));
        }

        key = attributes.get(1).getKey();
        assertThat(key, is(either(is("operation")).or(is("isError"))));
        if (key.equals("operation")) {
            assertThat(attributes.get(1).getValue(), is(OPERATION_NAME));
        } else {
            assertThat(attributes.get(1).getValue(), is(String.valueOf(isError)));
        }
    }

    @Test
    public void testTraceSpanFailure() {
        Throwable cause = new RuntimeException("Test failure");
        Mockito.when(openTelemetryClient.initiateInternalSpan(any(), any())).thenReturn(Try.failure(cause));
        Mockito.when(openTelemetryClient.endInternalSpan(any(), any(), any())).thenReturn(Try.failure(cause));
        asyncExecute(false)
                .test()
                .awaitCount(1)
                .assertError(ex -> {
                    assertThat(ex, is(instanceOf(PolyglotException.class)));
                    assertThat(ex.getMessage(), is("Failed to initiate span"));
                    return true;
                });
    }

    private Single<String> asyncExecute(boolean isError) {
        JsonObject event = new JsonObject()
                .put("operationName", OPERATION_NAME)
                .put("isError", isError);

        return jsEntity.asyncExecute(event.toString());
    }
}
