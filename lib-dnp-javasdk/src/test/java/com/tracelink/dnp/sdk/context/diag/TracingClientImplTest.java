package com.tracelink.dnp.sdk.context.diag;

import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.context.diag.TLTraceOperation;
import com.tracelink.dnp.api.context.diag.TracingClient;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.impl.InternalOperationInformation;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.tracing.TracingPolicy;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;

public class TracingClientImplTest {

    private static final String OPERATION_NAME = "testOperation";
    private TLOpenTelemetryClientVertxImpl openTelemetryClient;
    private TracingClient tracingClient;

    @Before
    public void beforeEach() {
        ModuleContext moduleContext = ModuleContext.builder()
                .withApplicationId("appId")
                .withAppName("appName")
                .withDeploymentName("deploymentName")
                .withManifestId("manifestId")
                .withModuleName("moduleName")
                .build();

        HeaderContextV2 context = new HeaderContextV2().withOwnerId("ownerId");
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2()
                .withContextualOwner("contextualOwner")
                .withLicensePlate("lp")
                .withContext(context);

        DnpContextBuilder builder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withModuleContext(moduleContext)
                .withHeader(header);

        openTelemetryClient = Mockito.mock(TLOpenTelemetryClientVertxImpl.class);
        tracingClient = new TracingClientImpl(builder, openTelemetryClient);
    }

    @Test
    public void testInitiateSpanSuccess() throws InternalServerErrorException {
        ArgumentCaptor<InternalOperationInformation> operationInformationCaptor = ArgumentCaptor.forClass(InternalOperationInformation.class);
        ArgumentCaptor<TracingPolicy> tracingPolicyCaptor = ArgumentCaptor.forClass(TracingPolicy.class);
        TLOperation tlOperation = Mockito.mock(TLOperation.class);
        Mockito.when(openTelemetryClient.initiateInternalSpan(operationInformationCaptor.capture(), tracingPolicyCaptor.capture()))
                .thenReturn(Try.success(tlOperation));

        TLTraceOperation operation = tracingClient.initiateSpan(OPERATION_NAME);
        assertThat(operation, is(tlOperation));

        InternalOperationInformation info = operationInformationCaptor.getValue();
        assertThat(info.getOperationIdentifier(), is(OPERATION_NAME));
        assertThat(info.getCustomAttributes(), is(new ArrayList<>()));
        assertThat(info.getApplicationId(), is("appId"));
        assertThat(info.getApplicationName(), is("appName"));
        assertThat(info.getDeploymentId(), is("deploymentName"));
        assertThat(info.getManifestId(), is("manifestId"));
        assertThat(info.getModuleName(), is("moduleName"));
        assertThat(info.getContextualOwnerId(), is("contextualOwner"));
        assertThat(info.getLicensePlate(), is("lp"));
        assertThat(info.getOwnerId(), is("ownerId"));
    }

    @Test
    public void testInitiateSpanWithTagsSuccess() throws InternalServerErrorException {
        ArgumentCaptor<InternalOperationInformation> operationInformationCaptor = ArgumentCaptor.forClass(InternalOperationInformation.class);
        ArgumentCaptor<TracingPolicy> tracingPolicyCaptor = ArgumentCaptor.forClass(TracingPolicy.class);
        TLOperation tlOperation = Mockito.mock(TLOperation.class);
        Mockito.when(openTelemetryClient.initiateInternalSpan(operationInformationCaptor.capture(), tracingPolicyCaptor.capture()))
                .thenReturn(Try.success(tlOperation));

        Map<String, String> tags = Map.of("tag1", "value1", "tag2", "value2");
        TLTraceOperation operation = tracingClient.initiateSpan(OPERATION_NAME, tags);
        assertThat(operation, is(tlOperation));

        List<Map.Entry<String, String>> expectedTags = new ArrayList<>(tags.entrySet());
        InternalOperationInformation info = operationInformationCaptor.getValue();
        assertThat(info.getOperationIdentifier(), is(OPERATION_NAME));
        assertThat(info.getCustomAttributes(), is(expectedTags));
        assertThat(info.getApplicationId(), is("appId"));
        assertThat(info.getApplicationName(), is("appName"));
        assertThat(info.getDeploymentId(), is("deploymentName"));
        assertThat(info.getManifestId(), is("manifestId"));
        assertThat(info.getModuleName(), is("moduleName"));
        assertThat(info.getContextualOwnerId(), is("contextualOwner"));
        assertThat(info.getLicensePlate(), is("lp"));
        assertThat(info.getOwnerId(), is("ownerId"));
    }

    @Test(expected = InternalServerErrorException.class)
    public void testInitiateSpanFailure() throws InternalServerErrorException {
        Throwable cause = new RuntimeException("Test failure");
        Mockito.when(openTelemetryClient.initiateInternalSpan(any(), any())).thenReturn(Try.failure(cause));

        try {
            tracingClient.initiateSpan(OPERATION_NAME);
        } catch (InternalServerErrorException ex) {
            assertThat(ex.getMessage(), is("Failed to initiate span"));
            assertThat(ex.getCause(), is(cause));
            throw ex;
        }
    }

    @Test
    public void testEndSpanSuccess() throws InternalServerErrorException {
        TLOperation tlOperation = Mockito.mock(TLOperation.class);
        ArgumentCaptor<TLOperation> operationCaptor = ArgumentCaptor.forClass(TLOperation.class);
        ArgumentCaptor<InternalOperationInformation> infoCaptor = ArgumentCaptor.forClass(InternalOperationInformation.class);
        ArgumentCaptor<Throwable> throwableCaptor = ArgumentCaptor.forClass(Throwable.class);

        Mockito.when(openTelemetryClient.endInternalSpan(operationCaptor.capture(), infoCaptor.capture(), throwableCaptor.capture()))
                .thenReturn(Try.success(null));

        tracingClient.endSpan(tlOperation);

        assertThat(operationCaptor.getValue(), is(tlOperation));
        assertThat(infoCaptor.getValue(), is(notNullValue()));
        assertThat(throwableCaptor.getValue(), is(nullValue()));
    }

    @Test
    public void testEndSpanThrowableSuccess() throws InternalServerErrorException {
        TLOperation tlOperation = Mockito.mock(TLOperation.class);
        Throwable cause = new RuntimeException("Test failure");
        ArgumentCaptor<TLOperation> operationCaptor = ArgumentCaptor.forClass(TLOperation.class);
        ArgumentCaptor<InternalOperationInformation> infoCaptor = ArgumentCaptor.forClass(InternalOperationInformation.class);
        ArgumentCaptor<Throwable> throwableCaptor = ArgumentCaptor.forClass(Throwable.class);

        Mockito.when(openTelemetryClient.endInternalSpan(operationCaptor.capture(), infoCaptor.capture(), throwableCaptor.capture()))
                .thenReturn(Try.success(null));

        tracingClient.endSpan(tlOperation, cause);

        assertThat(operationCaptor.getValue(), is(tlOperation));
        assertThat(infoCaptor.getValue(), is(notNullValue()));
        assertThat(throwableCaptor.getValue(), is(cause));
    }

    @Test(expected = InternalServerErrorException.class)
    public void testEndSpanFailure() throws InternalServerErrorException {
        TLOperation tlOperation = Mockito.mock(TLOperation.class);
        Throwable cause = new RuntimeException("Test failure");
        Mockito.when(openTelemetryClient.endInternalSpan(any(), any(), any())).thenReturn(Try.failure(cause));

        try {
            tracingClient.endSpan(tlOperation);
        } catch (InternalServerErrorException ex) {
            assertThat(ex.getMessage(), is("Failed to end span"));
            assertThat(ex.getCause(), is(cause));
            throw ex;
        }
    }
}
