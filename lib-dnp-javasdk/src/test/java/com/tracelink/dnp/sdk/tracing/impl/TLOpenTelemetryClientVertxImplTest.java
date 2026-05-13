package com.tracelink.dnp.sdk.tracing.impl;

import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.DispatchMemoOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.InternalOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessEventOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessMemoOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.SendEventOperationInformation;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;
import io.vertx.core.Context;
import io.vertx.core.MultiMap;
import io.vertx.core.impl.ContextInternal;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.spi.tracing.SpanKind;
import io.vertx.core.spi.tracing.TagExtractor;
import io.vertx.core.tracing.TracingPolicy;
import io.vertx.reactivex.core.Vertx;
import io.vertx.tracing.opentelemetry.TLOpenTelemetryVertxTracer;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import java.util.HashMap;
import java.util.Map;
import java.util.function.BiConsumer;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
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

    private static final String OPERATION_IDENTIFIER = "Query Post Processing";
    private static final String LICENSE_PLATE = "123456-abc";
    private static final String MODULE_NAME = "module-environment-manager";
    private static final String APP_NAME = "environment-manager";
    private static final String APP_ID = uuid();
    private static final String MANIFEST_ID = uuid();
    private static final String DEPLOYMENT_ID = uuid();
    private static final String OWNER_ID = uuid();

    private Iterable<Map.Entry<String, String>> vertxHeaders;
    private ArgumentCaptor<Context> vertxContextCaptor;
    private ArgumentCaptor<SpanKind> spanKindCaptor;
    private ArgumentCaptor<TracingPolicy> tracingPolicyCaptor;
    private ArgumentCaptor<ProcessEventOperationInformation> processEventOpInfoCaptor;
    private ArgumentCaptor<SendEventOperationInformation> sendEventOpInfoCaptor;
    private ArgumentCaptor<DispatchMemoOperationInformation> dispatchMemoOpInfoCaptor;
    private ArgumentCaptor<ProcessMemoOperationInformation> processMemoOpInfoCaptor;
    private ArgumentCaptor<InternalOperationInformation> internalOpInfoCaptor;
    private ArgumentCaptor<String> operationIdCaptor;
    private ArgumentCaptor<Iterable<Map.Entry<String, String>>> vertxHeadersCaptor;
    private ArgumentCaptor<TLOperation> operationCaptor;
    private ArgumentCaptor<Throwable> failureCaptor;
    private ArgumentCaptor<TraceMessageOperationInformation> processMessageOpInfoCaptor;

    @Mock
    private TLOpenTelemetryVertxTracer mockedVertxTracer;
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
        dispatchMemoOpInfoCaptor = ArgumentCaptor.forClass(DispatchMemoOperationInformation.class);
        processMemoOpInfoCaptor = ArgumentCaptor.forClass(ProcessMemoOperationInformation.class);
        internalOpInfoCaptor = ArgumentCaptor.forClass(InternalOperationInformation.class);
        operationIdCaptor = ArgumentCaptor.forClass(String.class);
        vertxHeadersCaptor = ArgumentCaptor.forClass(Iterable.class);
        operationCaptor = ArgumentCaptor.forClass(TLOperation.class);
        failureCaptor = ArgumentCaptor.forClass(Throwable.class);
        processMessageOpInfoCaptor = ArgumentCaptor.forClass(TraceMessageOperationInformation.class);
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

    @Test
    public void testDispatchMemo_Success() {
        Vertx mockedVertx = mockVertxForTracing(true);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        DispatchMemoOperationInformation operationInformation = buildDispatchMemoOperationInfo();
        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.dispatchMemo(operationInformation, TracingPolicy.PROPAGATE)
                .onSuccess(op -> {
                    assertThat(op, notNullValue());
                    verifyDispatchMemoArguments(operationInformation);
                })
                .onFailure(ex -> fail("Dispatch Memo operation failed."));
    }

    @Test
    public void testDispatchMemo_Failure() {
        Vertx mockedVertx = mockVertxForTracing(false);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        DispatchMemoOperationInformation operationInformation = buildDispatchMemoOperationInfo();
        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.dispatchMemo(operationInformation, TracingPolicy.PROPAGATE)
                .onSuccess(op -> fail("Dispatch Memo operation incorrectly succeeded."))
                .onFailure(ex -> {
                    assertThat(ex.getMessage(), is(SPAN_FAILURE_MESSAGE));
                    verifyDispatchMemoArguments(operationInformation);
                });
    }

    @Test
    public void testEndMemoDispatch_Success() {
        Vertx mockedVertx = mockVertxForTracing(true);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        DispatchMemoOperationInformation operationInformation = buildDispatchMemoOperationInfo();
        TLOperation operation = createTLOperation();
        Throwable failure = new BadRequestException("Request is very bad.");

        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.endMemoDispatch(operation, operationInformation, failure)
                .onSuccess(() -> verifyEndMemoDispatchArguments(operationInformation, operation, failure))
                .onFailure(ex -> fail("End Memo Dispatch operation failed."));
    }

    @Test
    public void testEndMemoDispatch_Failure() {
        Vertx mockedVertx = mockVertxForTracing(false);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        DispatchMemoOperationInformation operationInformation = buildDispatchMemoOperationInfo();
        TLOperation operation = createTLOperation();
        Throwable failure = new BadRequestException("Request is very bad.");

        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.endMemoDispatch(operation, operationInformation, failure)
                .onSuccess(() -> fail("End Memo Dispatch operation incorrectly succeeded."))
                .onFailure(ex -> {
                    assertThat(ex.getMessage(), is(SPAN_FAILURE_MESSAGE));
                    verifyEndMemoDispatchArguments(operationInformation, operation, failure);
                });
    }

    @Test
    public void testProcessMemo_Success() {
        Vertx mockedVertx = mockVertxForTracing(true);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        ProcessMemoOperationInformation operationInformation = buildProcessMemoOperationInfo();
        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.processMemo(operationInformation, TracingPolicy.PROPAGATE)
                .onSuccess(op -> {
                    assertThat(op, notNullValue());
                    verifyProcessMemoArguments(operationInformation);
                })
                .onFailure(ex -> fail("Process Memo operation failed."));
    }

    @Test
    public void testProcessMemo_Failure() {
        Vertx mockedVertx = mockVertxForTracing(false);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        ProcessMemoOperationInformation operationInformation = buildProcessMemoOperationInfo();
        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.processMemo(operationInformation, TracingPolicy.PROPAGATE)
                .onSuccess(op -> fail("Process Memo operation incorrectly succeeded."))
                .onFailure(ex -> {
                    assertThat(ex.getMessage(), is(SPAN_FAILURE_MESSAGE));
                    verifyProcessMemoArguments(operationInformation);
                });
    }

    @Test
    public void testEndMemoProcessing_Success() {
        Vertx mockedVertx = mockVertxForTracing(true);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        ProcessMemoOperationInformation operationInformation = buildProcessMemoOperationInfo();
        TLOperation operation = createTLOperation();
        Throwable failure = new BadRequestException("Request is very bad.");

        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.endMemoProcessing(operation, operationInformation, failure)
                .onSuccess(() -> verifyEndMemoProcessingArguments(operationInformation, operation, failure))
                .onFailure(ex -> fail("End Memo Processing operation failed."));
    }

    @Test
    public void testEndMemoProcessing_Failure() {
        Vertx mockedVertx = mockVertxForTracing(false);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        ProcessMemoOperationInformation operationInformation = buildProcessMemoOperationInfo();
        TLOperation operation = createTLOperation();
        Throwable failure = new BadRequestException("Request is very bad.");

        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.endMemoProcessing(operation, operationInformation, failure)
                .onSuccess(op -> fail("End Memo Processing operation incorrectly succeeded."))
                .onFailure(ex -> {
                    assertThat(ex.getMessage(), is(SPAN_FAILURE_MESSAGE));
                    verifyEndMemoProcessingArguments(operationInformation, operation, failure);
                });
    }

    @Test
    public void testInitiateInternalSpan_Success() {
        Vertx mockedVertx = mockVertxForTracing(true);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        InternalOperationInformation operationInformation = buildInternalOperationInfo(null);
        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.initiateInternalSpan(operationInformation, TracingPolicy.PROPAGATE)
                .onSuccess(op -> {
                    assertThat(op, notNullValue());
                    verifyInitiateInternalSpanArguments(operationInformation);
                })
                .onFailure(ex -> fail("Initiate Internal Span operation failed."));
    }

    @Test
    public void testInitiateInternalSpan_Failure() {
        Vertx mockedVertx = mockVertxForTracing(false);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        InternalOperationInformation operationInformation = buildInternalOperationInfo(null);
        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.initiateInternalSpan(operationInformation, TracingPolicy.PROPAGATE)
                .onSuccess(op -> fail("Initiate Internal Span operation incorrectly succeeded."))
                .onFailure(ex -> {
                    assertThat(ex.getMessage(), is(SPAN_FAILURE_MESSAGE));
                    verifyInitiateInternalSpanArguments(operationInformation);
                });
    }

    @Test
    public void testEndInternalSpan_Success() {
        Vertx mockedVertx = mockVertxForTracing(true);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        InternalOperationInformation operationInformation = buildInternalOperationInfo(null);
        TLOperation operation = createTLOperation();
        Throwable failure = new BadRequestException("Request is very bad.");

        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.endInternalSpan(operation, operationInformation, failure)
                .onSuccess(() -> verifyEndInternalSpanArguments(operationInformation, operation, failure))
                .onFailure(ex -> fail("End Internal Span operation failed."));
    }

    @Test
    public void testEndInternalSpan_Failure() {
        Vertx mockedVertx = mockVertxForTracing(false);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        InternalOperationInformation operationInformation = buildInternalOperationInfo(null);
        TLOperation operation = createTLOperation();
        Throwable failure = new BadRequestException("Failed miserably.");

        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.endInternalSpan(operation, operationInformation, failure)
                .onSuccess(op -> fail("End Internal Span operation incorrectly succeeded."))
                .onFailure(ex -> {
                    assertThat(ex.getMessage(), is(SPAN_FAILURE_MESSAGE));
                    verifyEndInternalSpanArguments(operationInformation, operation, failure);
                });
    }

    @Test
    public void testInternalOperationTagExtractor_NoCustomTags() {
        var operationInfo = createInternalOperationInfo();
        var tagExtractor = new TLOpenTelemetryClientVertxImpl.InternalOperationTagExtractor();

        assertThat(tagExtractor.len(operationInfo), is(11));
        assertDefaultTags(tagExtractor, operationInfo);
    }

    @Test
    public void testInternalOperationTagExtractor_MultipleCustomTags() {
        var customTags = new HashMap<String, String>();

        var customTag1Key = "fromId";
        customTags.put(customTag1Key, OWNER_ID);

        var customTag2Key = "queryResultCount";
        var customTag2Value = "200";
        customTags.put(customTag2Key, customTag2Value);

        var operationInfo = createInternalOperationInfo().withCustomAttributes(customTags);
        var tagExtractor = new TLOpenTelemetryClientVertxImpl.InternalOperationTagExtractor();

        assertThat(tagExtractor.len(operationInfo), is(13));
        assertDefaultTags(tagExtractor, operationInfo);

        // Assert custom tags
        assertThat(tagExtractor.name(operationInfo, 11), is(customTag1Key));
        assertThat(tagExtractor.value(operationInfo, 11), is(OWNER_ID));

        assertThat(tagExtractor.name(operationInfo, 12), is(customTag2Key));
        assertThat(tagExtractor.value(operationInfo, 12), is(customTag2Value));
    }

    @Test
    public void testProcessMessage_Success() {
        Vertx mockedVertx = mockVertxForTracing(true);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        TraceMessageOperationInformation operationInformation = buildProcessMessageOperationInfo();
        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.processMessage(operationInformation, TracingPolicy.PROPAGATE)
                .onSuccess(op -> {
                    assertThat(op, notNullValue());
                    verifyProcessMessageArguments(operationInformation);
                })
                .onFailure(ex -> fail("Process Message operation failed."));
    }

    @Test
    public void testProcessMessage_Failure() {
        Vertx mockedVertx = mockVertxForTracing(false);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        TraceMessageOperationInformation operationInformation = buildProcessMessageOperationInfo();
        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.processMessage(operationInformation, TracingPolicy.PROPAGATE)
                .onSuccess(op -> fail("Process Message operation incorrectly succeeded."))
                .onFailure(ex -> {
                    assertThat(ex.getMessage(), is(SPAN_FAILURE_MESSAGE));
                    verifyProcessMessageArguments(operationInformation);
                });
    }

    @Test
    public void testEndMessageProcessing_Success() {
        Vertx mockedVertx = mockVertxForTracing(true);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        TraceMessageOperationInformation operationInformation = buildProcessMessageOperationInfo();
        TLOperation operation = createTLOperation();
        Throwable failure = new BadRequestException("Request is very bad.");

        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.endMessageProcessing(operation, operationInformation, failure)
                .onSuccess(() -> verifyEndMessageProcessingArguments(operationInformation, operation, failure))
                .onFailure(ex -> fail("End Message Processing operation failed."));
    }

    @Test
    public void testEndMessageProcessing_Failure() {
        Vertx mockedVertx = mockVertxForTracing(false);
        ContextLogger mockedLogger = mock(ContextLogger.class);

        TraceMessageOperationInformation operationInformation = buildProcessMessageOperationInfo();
        TLOperation operation = createTLOperation();
        Throwable failure = new BadRequestException("Request is very bad.");

        TLOpenTelemetryClientVertxImpl openTelemetryClient =
                new TLOpenTelemetryClientVertxImpl(mockedVertx, mockedLogger);

        openTelemetryClient.endMessageProcessing(operation, operationInformation, failure)
                .onSuccess(op -> fail("End Message Processing operation incorrectly succeeded."))
                .onFailure(ex -> {
                    assertThat(ex.getMessage(), is(SPAN_FAILURE_MESSAGE));
                    verifyEndMessageProcessingArguments(operationInformation, operation, failure);
                });
    }

    @Test
    public void testProcessMessageOperationTagExtractor() {
        TraceMessageOperationInformation operationInfo = buildProcessMessageOperationInfo();
        TLOpenTelemetryClientVertxImpl.ProcessMessageOperationTagExtractor tagExtractor =
                new TLOpenTelemetryClientVertxImpl.ProcessMessageOperationTagExtractor();

        assertThat(tagExtractor.len(operationInfo), is(14));

        // Check a few default tags to ensure inheritance works properly
        assertThat(tagExtractor.name(operationInfo, 0), is("spanOperationType"));
        assertThat(tagExtractor.value(operationInfo, 0), is("PROCESS_MESSAGE"));
        assertThat(tagExtractor.name(operationInfo, 10), is("licensePlate"));
        assertThat(tagExtractor.value(operationInfo, 10), is(operationInfo.getLicensePlate()));

        // Check our new MPF specific custom tags
        assertThat(tagExtractor.name(operationInfo, 11), is("messageService"));
        assertThat(tagExtractor.value(operationInfo, 11), is(operationInfo.getMessageService()));

        assertThat(tagExtractor.name(operationInfo, 12), is("messageType"));
        assertThat(tagExtractor.value(operationInfo, 12), is(operationInfo.getMessageType()));

        assertThat(tagExtractor.name(operationInfo, 13), is("msgProcessingIdentifier"));
        assertThat(tagExtractor.value(operationInfo, 13), is(""));
    }

    private InternalOperationInformation createInternalOperationInfo() {
        return new InternalOperationInformation()
                .withSpanOperationType(OperationInformation.SpanOperationType.INTERNAL)
                .withOperationIdentifier(OPERATION_IDENTIFIER)
                .withProcessingIdentifier(LICENSE_PLATE)
                .withModuleName(MODULE_NAME)
                .withApplicationName(APP_NAME)
                .withApplicationId(APP_ID)
                .withManifestId(MANIFEST_ID)
                .withDeploymentId(DEPLOYMENT_ID)
                .withOwnerId(OWNER_ID)
                .withContextualOwnerId(OWNER_ID)
                .withLicensePlate(LICENSE_PLATE);
    }

    private void assertDefaultTags(TagExtractor tagExtractor, OperationInformation operationInfo) {
        // Assert all default tags provided by the SDK are present
        assertThat(tagExtractor.name(operationInfo, 0), is("spanOperationType"));
        assertThat(tagExtractor.value(operationInfo, 0), is("INTERNAL"));

        assertThat(tagExtractor.name(operationInfo, 1), is("operationIdentifier"));
        assertThat(tagExtractor.value(operationInfo, 1), is(OPERATION_IDENTIFIER));

        assertThat(tagExtractor.name(operationInfo, 2), is("processingIdentifier"));
        assertThat(tagExtractor.value(operationInfo, 2), is(LICENSE_PLATE));

        assertThat(tagExtractor.name(operationInfo, 3), is("moduleName"));
        assertThat(tagExtractor.value(operationInfo, 3), is(MODULE_NAME));

        assertThat(tagExtractor.name(operationInfo, 4), is("applicationName"));
        assertThat(tagExtractor.value(operationInfo, 4), is(APP_NAME));

        assertThat(tagExtractor.name(operationInfo, 5), is("applicationId"));
        assertThat(tagExtractor.value(operationInfo, 5), is(APP_ID));

        assertThat(tagExtractor.name(operationInfo, 6), is("deploymentId"));
        assertThat(tagExtractor.value(operationInfo, 6), is(DEPLOYMENT_ID));

        assertThat(tagExtractor.name(operationInfo, 7), is("manifestId"));
        assertThat(tagExtractor.value(operationInfo, 7), is(MANIFEST_ID));

        assertThat(tagExtractor.name(operationInfo, 8), is("ownerId"));
        assertThat(tagExtractor.value(operationInfo, 8), is(OWNER_ID));

        assertThat(tagExtractor.name(operationInfo, 9), is("contextualOwnerId"));
        assertThat(tagExtractor.value(operationInfo, 9), is(OWNER_ID));

        assertThat(tagExtractor.name(operationInfo, 10), is("licensePlate"));
        assertThat(tagExtractor.value(operationInfo, 10), is(LICENSE_PLATE));
    }

    private Vertx mockVertxForTracing(boolean success) {
        mockedVertxTracer = mock(TLOpenTelemetryVertxTracer.class);
        if (success) {
            when(mockedVertxTracer.receiveRequest(
                    any(Context.class), any(SpanKind.class),
                    any(TracingPolicy.class), any(ProcessEventOperationInformation.class),
                    any(String.class), any(Iterable.class), any(TagExtractor.class)))
                    .thenReturn(createTLOperation());
            when(mockedVertxTracer.receiveRequest(
                    any(Context.class), any(SpanKind.class),
                    any(TracingPolicy.class), any(ProcessMemoOperationInformation.class),
                    any(String.class), any(Iterable.class), any(TagExtractor.class)))
                    .thenReturn(createTLOperation());
            when(mockedVertxTracer.receiveRequest(
                    any(Context.class), any(SpanKind.class),
                    any(TracingPolicy.class), any(TraceMessageOperationInformation.class),
                    any(String.class), any(Iterable.class), any(TagExtractor.class)))
                    .thenReturn(createTLOperation());
            when(mockedVertxTracer.sendRequest(
                    any(Context.class), any(SpanKind.class),
                    any(TracingPolicy.class), any(SendEventOperationInformation.class),
                    any(String.class), any(BiConsumer.class), any(TagExtractor.class)))
                    .thenReturn(createTLOperation());
            when(mockedVertxTracer.sendRequest(
                    any(Context.class), any(SpanKind.class),
                    any(TracingPolicy.class), any(DispatchMemoOperationInformation.class),
                    any(String.class), any(BiConsumer.class), any(TagExtractor.class)))
                    .thenReturn(createTLOperation());
            when(mockedVertxTracer.initiateInternalSpan(any(TracingPolicy.class),
                    any(InternalOperationInformation.class), any(String.class), any(TagExtractor.class)))
                    .thenReturn(createTLOperation());
        } else {
            when(mockedVertxTracer.receiveRequest(
                    any(Context.class), any(SpanKind.class),
                    any(TracingPolicy.class), any(ProcessEventOperationInformation.class),
                    any(String.class), any(Iterable.class), any(TagExtractor.class)))
                    .thenThrow(new RuntimeException(SPAN_FAILURE_MESSAGE));
            when(mockedVertxTracer.receiveRequest(
                    any(Context.class), any(SpanKind.class),
                    any(TracingPolicy.class), any(ProcessMemoOperationInformation.class),
                    any(String.class), any(Iterable.class), any(TagExtractor.class)))
                    .thenThrow(new RuntimeException(SPAN_FAILURE_MESSAGE));
            doThrow(new RuntimeException(SPAN_FAILURE_MESSAGE))
                    .when(mockedVertxTracer)
                    .sendResponse(any(Context.class), any(ProcessEventOperationInformation.class),
                            any(TLOperation.class), any(Throwable.class), any(TagExtractor.class));
            doThrow(new RuntimeException(SPAN_FAILURE_MESSAGE))
                    .when(mockedVertxTracer)
                    .sendResponse(any(Context.class), any(ProcessMemoOperationInformation.class),
                            any(TLOperation.class), any(Throwable.class), any(TagExtractor.class));
            when(mockedVertxTracer.receiveRequest(
                    any(Context.class), any(SpanKind.class),
                    any(TracingPolicy.class), any(TraceMessageOperationInformation.class),
                    any(String.class), any(Iterable.class), any(TagExtractor.class)))
                    .thenThrow(new RuntimeException(SPAN_FAILURE_MESSAGE));
            doThrow(new RuntimeException(SPAN_FAILURE_MESSAGE))
                    .when(mockedVertxTracer)
                    .sendResponse(any(Context.class), any(TraceMessageOperationInformation.class),
                            any(TLOperation.class), any(Throwable.class), any(TagExtractor.class));
            when(mockedVertxTracer.sendRequest(
                    any(Context.class), any(SpanKind.class),
                    any(TracingPolicy.class), any(SendEventOperationInformation.class),
                    any(String.class), any(BiConsumer.class), any(TagExtractor.class)))
                    .thenThrow(new RuntimeException(SPAN_FAILURE_MESSAGE));
            when(mockedVertxTracer.sendRequest(
                    any(Context.class), any(SpanKind.class),
                    any(TracingPolicy.class), any(DispatchMemoOperationInformation.class),
                    any(String.class), any(BiConsumer.class), any(TagExtractor.class)))
                    .thenThrow(new RuntimeException(SPAN_FAILURE_MESSAGE));
            doThrow(new RuntimeException(SPAN_FAILURE_MESSAGE))
                    .when(mockedVertxTracer)
                    .receiveResponse(any(Context.class), any(SendEventOperationInformation.class),
                            any(TLOperation.class), any(Throwable.class), any(TagExtractor.class));
            doThrow(new RuntimeException(SPAN_FAILURE_MESSAGE))
                    .when(mockedVertxTracer)
                    .receiveResponse(any(Context.class), any(DispatchMemoOperationInformation.class),
                            any(TLOperation.class), any(Throwable.class), any(TagExtractor.class));
            when(mockedVertxTracer.initiateInternalSpan(any(TracingPolicy.class),
                    any(InternalOperationInformation.class), any(String.class), any(TagExtractor.class)))
                    .thenThrow(new RuntimeException(SPAN_FAILURE_MESSAGE));
            doThrow(new RuntimeException(SPAN_FAILURE_MESSAGE))
                    .when(mockedVertxTracer)
                    .endInternalSpan(any(InternalOperationInformation.class), any(TLOperation.class),
                            any(Throwable.class), any(TagExtractor.class));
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
                .withDeploymentId(uuid())
                .withApplicationId(uuid())
                .withLicensePlate("z7Yui0")
                .withVertxHeaders(vertxHeaders);
    }

    private SendEventOperationInformation buildSendEventOperationInfo() {
        return new SendEventOperationInformation()
                .withOperationIdentifier("environment-manager:modify-deploymentInformation:v1")
                .withSpanOperationType(OperationInformation.SpanOperationType.SEND_EVENT)
                .withDeploymentId(uuid())
                .withApplicationId(uuid())
                .withLicensePlate("z7Yui0")
                .withVertxHeaders(vertxHeaders);
    }

    private DispatchMemoOperationInformation buildDispatchMemoOperationInfo() {
        return new DispatchMemoOperationInformation()
                .withOperationIdentifier("memo1")
                .withSpanOperationType(OperationInformation.SpanOperationType.DISPATCH_MEMO)
                .withDeploymentId(uuid())
                .withApplicationId(uuid())
                .withLicensePlate("z7Yui0")
                .withVertxHeaders(vertxHeaders)
                .withOutgoingHeaders(new TLJsonObject());
    }

    private ProcessMemoOperationInformation buildProcessMemoOperationInfo() {
        return new ProcessMemoOperationInformation()
                .withOperationIdentifier("memo1")
                .withSpanOperationType(OperationInformation.SpanOperationType.PROCESS_MEMO)
                .withDeploymentId(uuid())
                .withApplicationId(uuid())
                .withLicensePlate("z7Yui0")
                .withVertxHeaders(vertxHeaders)
                .withInternalRequestHeaders(new HeadersInternalRequestHeaderV2()
                        .withTraceparent("xyz").withTracestate("xyz"));
    }

    private InternalOperationInformation buildInternalOperationInfo(Map<String, String> customAttributes) {
        return new InternalOperationInformation()
                .withOperationIdentifier("Query Post Processing")
                .withSpanOperationType(OperationInformation.SpanOperationType.INTERNAL)
                .withDeploymentId(uuid())
                .withApplicationId(uuid())
                .withLicensePlate(RandomStringUtils.randomAlphanumeric(6))
                .withCustomAttributes(customAttributes);
    }

    private TraceMessageOperationInformation buildProcessMessageOperationInfo() {
        return new TraceMessageOperationInformation()
                .withOperationIdentifier("testMessageType")
                .withSpanOperationType(OperationInformation.SpanOperationType.PROCESS_MESSAGE)
                .withDeploymentId(uuid())
                .withApplicationId(uuid())
                .withLicensePlate("z7Yui0")
                .withMessageService("testMessageService")
                .withMessageType("testMessageType")
                .withInternalRequestHeaders(new HeadersInternalRequestHeaderV2()
                        .withTraceparent("xyz").withTracestate("xyz"));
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

    private void verifyDispatchMemoArguments(DispatchMemoOperationInformation operationInformation) {
        verify(mockedVertxTracer, times(1))
                .sendRequest(vertxContextCaptor.capture(), spanKindCaptor.capture(),
                        tracingPolicyCaptor.capture(), dispatchMemoOpInfoCaptor.capture(),
                        operationIdCaptor.capture(), any(BiConsumer.class),
                        any(TagExtractor.class));

        assertThat(vertxContextCaptor.getValue(), is(mockedVertxContext));
        assertThat(spanKindCaptor.getValue(), is(SpanKind.MESSAGING));
        assertThat(tracingPolicyCaptor.getValue(), is(TracingPolicy.PROPAGATE));
        assertThat(dispatchMemoOpInfoCaptor.getValue(), is(operationInformation));
        assertThat(operationIdCaptor.getValue(), is(operationInformation.getOperationIdentifier()));
    }

    private void verifyEndMemoDispatchArguments(DispatchMemoOperationInformation operationInformation,
                                                TLOperation operation,
                                                Throwable failure) {
        verify(mockedVertxTracer, times(1))
                .receiveResponse(vertxContextCaptor.capture(), dispatchMemoOpInfoCaptor.capture(),
                        operationCaptor.capture(), failureCaptor.capture(), any(TagExtractor.class));

        assertThat(vertxContextCaptor.getValue(), is(mockedVertxContext));
        assertThat(dispatchMemoOpInfoCaptor.getValue(), is(operationInformation));
        assertThat(operationCaptor.getValue(), is(operation));
        assertThat(failureCaptor.getValue(), is(failure));
    }

    private void verifyProcessMemoArguments(ProcessMemoOperationInformation operationInformation) {
        verify(mockedVertxTracer, times(1))
                .receiveRequest(vertxContextCaptor.capture(), spanKindCaptor.capture(),
                        tracingPolicyCaptor.capture(), processMemoOpInfoCaptor.capture(),
                        operationIdCaptor.capture(), any(Iterable.class),
                        any(TagExtractor.class));

        assertThat(vertxContextCaptor.getValue(), is(mockedVertxContext));
        assertThat(spanKindCaptor.getValue(), is(SpanKind.RPC));
        assertThat(tracingPolicyCaptor.getValue(), is(TracingPolicy.PROPAGATE));
        assertThat(processMemoOpInfoCaptor.getValue(), is(operationInformation));
        assertThat(operationIdCaptor.getValue(), is(operationInformation.getOperationIdentifier()));
    }

    private void verifyEndMemoProcessingArguments(ProcessMemoOperationInformation operationInformation,
                                                  TLOperation operation,
                                                  Throwable failure) {
        verify(mockedVertxTracer, times(1))
                .sendResponse(vertxContextCaptor.capture(), processMemoOpInfoCaptor.capture(),
                        operationCaptor.capture(), failureCaptor.capture(), any(TagExtractor.class));

        assertThat(vertxContextCaptor.getValue(), is(mockedVertxContext));
        assertThat(processMemoOpInfoCaptor.getValue(), is(operationInformation));
        assertThat(operationCaptor.getValue(), is(operation));
        assertThat(failureCaptor.getValue(), is(failure));
    }

    private void verifyInitiateInternalSpanArguments(InternalOperationInformation operationInformation) {
        verify(mockedVertxTracer, times(1))
                .initiateInternalSpan(tracingPolicyCaptor.capture(), internalOpInfoCaptor.capture(),
                        operationIdCaptor.capture(), any(TagExtractor.class));

        assertThat(tracingPolicyCaptor.getValue(), is(TracingPolicy.PROPAGATE));
        assertThat(internalOpInfoCaptor.getValue(), is(operationInformation));
        assertThat(operationIdCaptor.getValue(), is(operationInformation.getOperationIdentifier()));
    }

    private void verifyEndInternalSpanArguments(InternalOperationInformation operationInformation,
                                                TLOperation operation,
                                                Throwable failure) {
        verify(mockedVertxTracer, times(1))
                .endInternalSpan(internalOpInfoCaptor.capture(), operationCaptor.capture(),
                        failureCaptor.capture(), any(TagExtractor.class));

        assertThat(internalOpInfoCaptor.getValue(), is(operationInformation));
        assertThat(operationCaptor.getValue(), is(operation));
        assertThat(failureCaptor.getValue(), is(failure));
    }

    private void verifyProcessMessageArguments(TraceMessageOperationInformation operationInformation) {
        verify(mockedVertxTracer, times(1))
                .receiveRequest(vertxContextCaptor.capture(), spanKindCaptor.capture(),
                        tracingPolicyCaptor.capture(), processMessageOpInfoCaptor.capture(),
                        operationIdCaptor.capture(), any(Iterable.class),
                        any(TagExtractor.class));

        assertThat(vertxContextCaptor.getValue(), is(mockedVertxContext));
        assertThat(spanKindCaptor.getValue(), is(SpanKind.MESSAGING));
        assertThat(tracingPolicyCaptor.getValue(), is(TracingPolicy.PROPAGATE));
        assertThat(processMessageOpInfoCaptor.getValue(), is(operationInformation));
        assertThat(operationIdCaptor.getValue(), is(operationInformation.getOperationIdentifier()));
    }

    private void verifyEndMessageProcessingArguments(TraceMessageOperationInformation operationInformation,
                                                     TLOperation operation,
                                                     Throwable failure) {
        verify(mockedVertxTracer, times(1))
                .sendResponse(vertxContextCaptor.capture(), processMessageOpInfoCaptor.capture(),
                        operationCaptor.capture(), failureCaptor.capture(), any(TagExtractor.class));

        assertThat(vertxContextCaptor.getValue(), is(mockedVertxContext));
        assertThat(processMessageOpInfoCaptor.getValue(), is(operationInformation));
        assertThat(operationCaptor.getValue(), is(operation));
        assertThat(failureCaptor.getValue(), is(failure));
    }
}
