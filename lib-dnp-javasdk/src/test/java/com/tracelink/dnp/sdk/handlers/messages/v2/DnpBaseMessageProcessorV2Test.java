/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageContext;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.configuration.BusinessContextConfiguration;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLNotificationMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLNotificationReturnV2;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.appregister.HandlerStyle;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpNotificationProcessorRxV2;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.TestMpfMessageV2;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.PojoSchemaUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.impl.ContextInternal;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.spi.tracing.SpanKind;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.core.tracing.TracingPolicy;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.logging.ContextKeys.BUSINESS_CONTEXT;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.CONSUMER_BATCH_ID_KEY;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.CONSUMER_CLIENT_ID_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockV2Message;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.MULTIREGION_PROCESSOR_MESSAGE_COUNT;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.EXPECTED_TIMEOUT_ERROR_MESSAGE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MAX_MESSAGE_PROCESSING_TIME_IN_MINS_DEFAULT;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.contains;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({PojoSchemaUtils.class, JsonSchemaManager.class, MultiRegionMessageUtils.class,
        NotificationMessageUtils.class, RequestMessageUtils.class, ModuleCollection.class, MessageUtils.class})
public class DnpBaseMessageProcessorV2Test extends MPFTestBaseHelper {

    private final Message message = new Message().withMessageClass(MPFMessageClass.DECIDER_REQUEST);
    private final MPFIntermediateMessageV2 intermediateMessageV2 = new MPFIntermediateMessageV2(message, contextReqs);
    private ModuleContext moduleContext;
    private TLMessagePipelineManager pipelineManager;
    private DnpNotificationProcessorRxV2 processor;
    private final DnpContextRx context = mock(DnpContextRx.class);
    private MPFS3Helper mpfs3Helper;
    private VertxTracer mockedTracer;
    private Vertx localVertx;

    @Before
    public void beforeEach() throws Exception {
        mockedTracer = mock(VertxTracer.class);
        VertxInternal vertxInternal = mock(VertxInternal.class);
        ContextInternal contextInternal = mock(ContextInternal.class);
        when(vertxInternal.tracer()).thenReturn(mockedTracer);
        when(vertxInternal.getOrCreateContext()).thenReturn(contextInternal);

        localVertx = mock(Vertx.class);
        when(localVertx.getDelegate()).thenReturn(vertxInternal);
        message.setPayloadSchemaName(TestMpfMessageV2.class.getName());
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext(this.getClass());
        ContextLogger contextLogger = UnitTestUtils.createUnitTestLogger(getClass());
        intermediateMessageV2.withContextLogger(contextLogger)
                .withUpdatedHeader(new HeadersInternalRequestHeaderV2().withContext(new HeaderContextV2()));
        when(context.log()).thenReturn(contextLogger);
        mpfs3Helper = mock(MPFS3Helper.class);

        JsonSchemaManager schemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.when(schemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());

        PowerMockito.mockStatic(JsonSchemaManager.class);
        PowerMockito.when(JsonSchemaManager.getInstance(any())).thenReturn(schemaManager);

        pipelineManager = mock(TLMessagePipelineManager.class);
        when(pipelineManager.getModuleContext()).thenReturn(moduleContext);
        when(pipelineManager.getContextLogger()).thenReturn(contextLogger);
        processor = createProcessor(new MessageHandlerV2());
        initTLBuilderMock(context, intermediateMessageV2);
        TranslateClient translate = mock(TranslateClient.class);
        when(context.translate()).thenReturn(translate);
        PowerMockito.mockStatic(MultiRegionMessageUtils.class, CALLS_REAL_METHODS);
        PowerMockito.mockStatic(NotificationMessageUtils.class);
        PowerMockito.mockStatic(RequestMessageUtils.class);
        ForwardingOutboundMpfMessageV1 outboundMpfMessageV1 = new ForwardingOutboundMpfMessageV1();
        PowerMockito.doReturn(Single.just(outboundMpfMessageV1)).when(MultiRegionMessageUtils.class, "saveMessageAndCreateOutboundPayload", any(), any(), any());
        PowerMockito.doReturn(Single.just(message)).when(RequestMessageUtils.class, "createOutboundMpfRequestMessage", any(), any(), any(), any());
    }

    @After
    public void afterEach() {
        ModuleCollection.removeAll(moduleContext);
    }

    @Test
    public void testDecodePayloadPojo() {
        PowerMockito.mockStatic(PojoSchemaUtils.class);
        PowerMockito.when(PojoSchemaUtils.getFullClassName(anyString())).thenReturn(TestMpfMessageV2.class.getName());

        String name = "testDecodePayloadPojo";
        String payload = String.format("{\"name\":\"%s\"}", name);

        processor.decodeAndValidatePayload(intermediateMessageV2, payload)
                .doOnSuccess(msg -> {
                    assertThat(msg.getDecodedPayload(), is(instanceOf(TestMpfMessageV2.class)));
                    TestMpfMessageV2 mpfMessageV2 = (TestMpfMessageV2) msg.getDecodedPayload();
                    assertThat(mpfMessageV2.getName(), is(name));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testDecodePayloadJson() {
        PowerMockito.mockStatic(PojoSchemaUtils.class);
        PowerMockito.when(PojoSchemaUtils.getFullClassName(anyString())).thenReturn("not.a.real.classname");

        String name = "testDecodePayloadJson";
        String payload = String.format("{\"name\":\"%s\"}", name);

        processor.decodeAndValidatePayload(intermediateMessageV2, payload)
                .doOnSuccess(msg -> {
                    assertThat(msg.getDecodedPayload(), is(instanceOf(TLJsonObject.class)));
                    TLJsonObject mpfMessageV2 = (TLJsonObject) msg.getDecodedPayload();
                    assertThat(mpfMessageV2.getString("name"), is(name));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testPopulateLogger() {
        PowerMockito.mockStatic(PojoSchemaUtils.class);
        PowerMockito.when(PojoSchemaUtils.getFullClassName(anyString())).thenReturn(TestMpfMessageV2.class.getName());
        processor.populateLogger(intermediateMessageV2.withConsumerClientId("consumerClientId").withConsumerBatchId("consumerBatchId"))
                .doOnSuccess(msg -> {
                    assertThat(msg.getContextLogger().getName(),
                            is("com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2Test.MessageHandlerV2"));
                    assertEquals("consumerClientId", msg.getContextLogger().getBusinessContext().get(CONSUMER_CLIENT_ID_KEY));
                    assertEquals("consumerBatchId", msg.getContextLogger().getBusinessContext().get(CONSUMER_BATCH_ID_KEY));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testPopulateLoggerJs() {
        DnpNotificationProcessorRxV2 processor = createJsProcessor(new MessageHandlerV2());
        processor.populateLogger(intermediateMessageV2)
                .doOnSuccess(msg -> {
                    assertThat(msg.getContextLogger().getName(),
                            is("/js/handler.js"));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testGetHandlerExecutionTimeout() {
        int msInMin = 60 * 1000;
        when(pipelineManager.getMessagePipelines()).thenReturn(List.of());
        assertEquals(msInMin * MAX_MESSAGE_PROCESSING_TIME_IN_MINS_DEFAULT,
                processor.getHandlerExecutionTimeout());

        TLMessagePipeline pipeline = mock(TLMessagePipeline.class);
        when(pipelineManager.getMessagePipelines()).thenReturn(List.of(pipeline));
        when(pipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMaxMessageProcessingTimeInMins(2));
        assertEquals(msInMin * 2, processor.getHandlerExecutionTimeout());
        when(pipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMaxMessageProcessingTimeInMins(2)
                .withIsParallelConsumerEnabled(false)
                .withParallelConsumer(new ParallelConsumer()
                        .withMaxMessageProcessingTimeInMins(4)));
        assertEquals(msInMin * 2, processor.getHandlerExecutionTimeout());
        when(pipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMaxMessageProcessingTimeInMins(2)
                .withIsParallelConsumerEnabled(true));
        assertEquals(msInMin * 2, processor.getHandlerExecutionTimeout());
        when(pipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMaxMessageProcessingTimeInMins(2)
                .withIsParallelConsumerEnabled(true)
                .withParallelConsumer(new ParallelConsumer()));
        assertEquals(msInMin * MAX_MESSAGE_PROCESSING_TIME_IN_MINS_DEFAULT,
                processor.getHandlerExecutionTimeout());
        when(pipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMaxMessageProcessingTimeInMins(2)
                .withIsParallelConsumerEnabled(true)
                .withParallelConsumer(new ParallelConsumer()
                        .withMaxMessageProcessingTimeInMins(4)));
        assertEquals(msInMin * 4, processor.getHandlerExecutionTimeout());

        TLMessagePipeline pipeline2 = mock(TLMessagePipeline.class);
        when(pipelineManager.getMessagePipelines()).thenReturn(List.of(pipeline, pipeline2));
        when(pipeline2.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMaxMessageProcessingTimeInMins(6));
        assertEquals(msInMin * 6, processor.getHandlerExecutionTimeout());
    }

    @Test
    public void testFormatTimeoutErrorRx() {
        processor.formatTimeoutError(new TimeoutException())
                .test()
                .assertError(TimeoutException.class)
                .assertErrorMessage(String.format(EXPECTED_TIMEOUT_ERROR_MESSAGE,
                        MessageHandlerV2.class.getSimpleName()));
    }

    @Test
    public void testFormatTimeoutErrorJs() {
        DnpNotificationProcessorRxV2 processor = createJsProcessor(new MessageHandlerV2());
        processor.formatTimeoutError(new TimeoutException())
                .test()
                .assertError(TimeoutException.class)
                .assertErrorMessage(String.format(EXPECTED_TIMEOUT_ERROR_MESSAGE,
                        "/js/handler.js"));
    }

    @Test
    public void testCreateAllOutboundMessages() {
        Message message = intermediateMessageV2.getMessage().withContext(new MessageContext()
                .withPublishingOwnerId(OWNER_ID).withHeaders(new HeadersInternalRequestHeaderV2()
                        .withDataspace(MPFBaseUtil.DATASPACE)));
        List<Message> outboundMessages = new ArrayList<>();
        outboundMessages.add(message);
        var verticleMessenger = new VerticleMessenger(VERTX, moduleContext, context.log());
        var metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext,
                verticleMessenger,
                metricRegistry);
        processor.createAllOutgoingOutboundMessages(outboundMessages, intermediateMessageV2, mpfs3Helper)
                .test()
                .assertNoErrors();
        assertEquals(0.0, metricRegistry.counter(MULTIREGION_PROCESSOR_MESSAGE_COUNT).count(), 0.0);
        outboundMessages.get(0).setDestinationTLRegion(OTHER_REGION);
        processor.createAllOutgoingOutboundMessages(outboundMessages, intermediateMessageV2, mpfs3Helper)
                .test()
                .assertNoErrors();
        assertEquals(1.0, metricRegistry.counter(MULTIREGION_PROCESSOR_MESSAGE_COUNT).count(), 0.0);
        processor.createAllOutgoingOutboundMessages(outboundMessages, intermediateMessageV2, mpfs3Helper)
                .test()
                .assertNoErrors();
        assertEquals(2.0, metricRegistry.counter(MULTIREGION_PROCESSOR_MESSAGE_COUNT).count(), 0.0);
    }

    /**
     * Loop a set of increasingly specific business context keys.  In each iteration of the loop, create a
     * message processor configured with current and all previous business context keys.  Query for that processor's
     * log config against a specified message service / type pair.  Each time the log config for the most specific
     * key should be matched.  Verify the expected result by checking the name of the first logging rule.
     */
    @Test
    public void testGetLogConfig() {
        String[] businessContextKeys = new String[] {
            "\"foo:message-type\":[{\"expression\":\"$.actionType\",\"name\":\"typeRule\"}]",
            "\"foo:message-type:v1\":[{\"expression\":\"$.actionType\",\"name\":\"typeVersionRule\"}]",
            "\"foo:message-service:v1:*\":[{\"expression\":\"$.actionType\",\"name\":\"serviceRule\"}]",
            "\"foo:message-service:v1:foo:message-type\":[{\"expression\":\"$.actionType\",\"name\":\"serviceTypeRule\"}]",
            "\"foo:message-service:v1:foo:message-type:v1\":[{\"expression\":\"$.actionType\",\"name\":\"serviceTypeVersionRule\"}]",
        };

        String[] expectedRuleNames = {
            "typeRule",
            "typeVersionRule",
            "serviceRule",
            "serviceTypeRule",
            "serviceTypeVersionRule"
        };

        String messageType = "foo:message-type:v1"; // "foo:message-service:v1" from annotation will be prepended
        StringBuilder businessContextKeysConcat = new StringBuilder();
        ContextLogger contextLogger = mock(ContextLogger.class);
        for (int i=0; i < businessContextKeys.length; i++) {
            // append to the business context json
            if (businessContextKeysConcat.length() > 0) {
                businessContextKeysConcat.append(", ");
            }
            businessContextKeysConcat.append(businessContextKeys[i]);
            JsonObject businessContextJson = JsonObject.fromJson("{" + businessContextKeysConcat + "}").get();

            // Construct the mpdule config with the given business context.
            JsonObject moduleConfig = new JsonObject();
            moduleConfig.put("logging", new JsonObject().put(BUSINESS_CONTEXT, businessContextJson));

            // Constructor the processor with the given module config.
            DnpNotificationProcessorRxV2 processor = createProcessor(new MessageHandlerV2(), moduleConfig);

            // Query for the log config
            List<BusinessContextConfiguration.Rule> rules = processor.getLogConfig(messageType);

            // Based on how we configured the business context rules, we should only get one rule back each time.
            assertEquals(1, rules.size());
            assertEquals(expectedRuleNames[i], rules.get(0).getName());
            processor.logMessageResponse(contextLogger, "messageServiceFromMessage",
                    messageType, 1L, new TLDeciderReturnV2().withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE));
        }
        verify(contextLogger).addBusinessContext(eq(Map.ofEntries(Map.entry("typeRule", "DECIDER_RESPONSE"))));
        verify(contextLogger).addBusinessContext(eq(Map.ofEntries(Map.entry("typeVersionRule", "DECIDER_RESPONSE"))));
        verify(contextLogger).addBusinessContext(eq(Map.ofEntries(Map.entry("serviceRule", "DECIDER_RESPONSE"))));
        verify(contextLogger).addBusinessContext(eq(Map.ofEntries(Map.entry("serviceTypeRule", "DECIDER_RESPONSE"))));
        verify(contextLogger).addBusinessContext(eq(Map.ofEntries(Map.entry("serviceTypeVersionRule", "DECIDER_RESPONSE"))));
    }

    @Test
    public void testLogMessage() {
        DnpNotificationProcessorRxV2 processor = createProcessor(new MessageHandlerV2());

        // non-null message service from message -- should log using passed message service
        ContextLogger contextLogger = mock(ContextLogger.class);
        processor.logMessage(contextLogger, "messageServiceFromMessage", "messageTypeFromMessage", null);
        verify(contextLogger).info(anyString(), eq("messageServiceFromMessage:messageTypeFromMessage"), eq(false));

        // null message service from message -- should log the message service from processor annotation
        contextLogger = mock(ContextLogger.class);
        processor.logMessage(contextLogger, null, "messageTypeFromMessage", null);
        verify(contextLogger).info(anyString(), eq("foo:message-service:v1:messageTypeFromMessage"), eq(false));
    }

    @Test
    public void testLogMessageResponse() {
        DnpNotificationProcessorRxV2 processor = createProcessor(new MessageHandlerV2());

        // non-null message service from message -- should log using passed message service
        ContextLogger contextLogger = mock(ContextLogger.class);
        processor.logMessageResponse(contextLogger, "messageServiceFromMessage", "messageTypeFromMessage", 1L, new TestMpfMessageV2());
        verify(contextLogger).info(anyString(), eq("messageServiceFromMessage:messageTypeFromMessage"), anyLong());

        // null message service from message -- should log the message service from processor annotation
        contextLogger = mock(ContextLogger.class);
        processor.logMessageResponse(contextLogger, null, "messageTypeFromMessage", 1L, new TestMpfMessageV2());
        verify(contextLogger).info(anyString(), eq("foo:message-service:v1:messageTypeFromMessage"), anyLong());
    }

    @Test
    public void testLogMessageResponse2WithThrowable() {
        DnpNotificationProcessorRxV2 processor = createProcessor(new MessageHandlerV2());

        // non-null message service from message -- should log using passed message service
        ContextLogger contextLogger = mock(ContextLogger.class);
        Throwable throwable = mock(Throwable.class);
        processor.logMessageResponse(contextLogger, "messageServiceFromMessage", "messageTypeFromMessage", 1L, throwable);
        verify(contextLogger).error(contains("messageServiceFromMessage:messageTypeFromMessage"), eq(throwable));

        // null message service from message -- should log the message service from processor annotation
        contextLogger = mock(ContextLogger.class);
        processor.logMessageResponse(contextLogger, null, "messageTypeFromMessage", 1L, throwable);
        verify(contextLogger).error(contains("foo:message-service:v1:messageTypeFromMessage"), eq(throwable));
    }

    @Test
    public void testUpdateHeaders() {
        DnpNotificationProcessorRxV2 processor = createProcessor(new MessageHandlerV2());
        Message message1 = createMockV2Message(UnitTestUtils.createUnitTestLogger(this.getClass()));
        Map<String, Object> stack = new HashMap<>();
        message1.getContext().getHeaders().setStack(stack);
        intermediateMessageV2.setMessage(message1);

        mockStatic(MessageUtils.class);
        processor.updateHeaders(intermediateMessageV2)
                .doOnSuccess(msg -> CallStackUtils.pushMessageToCallStack(moduleContext, mock(ContextLogger.class),
                        msg.getMessage()))
                .test()
                .assertNoErrors()
                .assertValue(val -> moduleContext.getApplicationName().equals(val.getUpdatedHeader().getContext().getAppName()))
                .assertValue(val -> stack.get("0").equals(val.getUpdatedHeader().getStack().get("0")));
        verifyStatic(MessageUtils.class);
        MessageUtils.trimLicensePlateIfNeeded(any(HeadersInternalRequestHeaderV2.class), any(ModuleContext.class), any(ContextLogger.class));
    }

    @Test
    public void testBuildSpanOperationInfo() {

        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withLicensePlate("test-lp")
                .withEnableTracing(true);
        headers.setContext(new HeaderContextV2().withOwnerId("test-owner"));

        intermediateMessageV2.setUpdatedHeader(headers);
        intermediateMessageV2.getMessage().setMessageService("testSvc");
        intermediateMessageV2.getMessage().setMessageType("testType");

        TraceMessageOperationInformation info = processor.buildSpanOperationInfo(intermediateMessageV2, "proc-123");

        assertEquals("PROCESS_MESSAGE", info.getSpanOperationType().name());
        assertEquals("testType", info.getOperationIdentifier());
        assertEquals("proc-123", info.getMsgProcessingIdentifier());
        assertEquals("testSvc", info.getMessageService());
        assertEquals("testType", info.getMessageType());
        assertEquals("test-lp", info.getLicensePlate());
        assertEquals("test-owner", info.getOwnerId());
        assertEquals(headers, info.getInternalRequestHeaders());
    }

    @Test
    public void testInitiateSpan() {
        TraceMessageOperationInformation info = new TraceMessageOperationInformation();
        info.withInternalRequestHeaders(new HeadersInternalRequestHeaderV2()); // Prevent NPE

        TLOperation mockOp = mock(TLOperation.class);
        when(mockedTracer.receiveRequest(any(), any(), any(), any(), any(), any(), any())).thenReturn(mockOp);

        // Execute with enableTracing = true
        Try<TLOperation> result = processor.initiateSpan(info, true);

        // Verify Vert.x tracer was called with ALWAYS policy and MESSAGING SpanKind
        assertTrue(result.isSuccess());
        verify(mockedTracer).receiveRequest(any(), eq(SpanKind.MESSAGING), eq(TracingPolicy.ALWAYS), eq(info), any(), any(), any());
    }

    @Test
    public void testHandleSpanInitiationWithNullEnableTracing() {
        intermediateMessageV2.setUpdatedHeader(new HeadersInternalRequestHeaderV2()
                .withContext(new HeaderContextV2())
                .withLicensePlate("test-lp"));

        AtomicReference<TraceMessageOperationInformation> operationInfoRef = new AtomicReference<>();
        AtomicReference<TLOperation> operationRef = new AtomicReference<>();
        AtomicReference<String> licensePlateRef = new AtomicReference<>();

        processor.handleSpanInitiation(intermediateMessageV2, operationInfoRef, operationRef, licensePlateRef);

        assertNull(operationInfoRef.get());
        assertNull(operationRef.get());
        assertNull(licensePlateRef.get());
        verify(mockedTracer, never()).receiveRequest(any(), any(), any(), any(), any(), any(), any());
    }

    @Test
    public void testEndSpan() {
        TraceMessageOperationInformation info = new TraceMessageOperationInformation();
        TLOperation mockOp = mock(TLOperation.class);
        Throwable exception = new RuntimeException("test error");

        // Execute
        Try<Void> result = processor.endSpan(mockOp, info, exception);

        // Verify Vert.x tracer sendResponse was triggered
        assertTrue(result.isSuccess());
        verify(mockedTracer).sendResponse(any(), eq(info), eq(mockOp), eq(exception), any());
    }

    private DnpNotificationProcessorRxV2 createProcessor(TLNotificationMessageHandlerRxV2<?> messageHandler) {
        return createProcessor(messageHandler, new JsonObject());
    }

    private DnpNotificationProcessorRxV2 createProcessor(TLNotificationMessageHandlerRxV2<?> messageHandler, JsonObject moduleConfig) {
        DnpMessageProcessorV2Builder messageProcessorBuilder =
            (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                .withMessageHandler(messageHandler)
                .withVertx(localVertx)
                .withModuleConfig(moduleConfig)
                .withModuleContext(moduleContext)
                .withLicensePlate("lp")
                .withScanRecord(createScanRecord(messageHandler))
                .withPipelineManager(pipelineManager);

        return new DnpNotificationProcessorRxV2(messageProcessorBuilder);
    }

    private DnpNotificationProcessorRxV2 createJsProcessor(TLNotificationMessageHandlerRxV2<?> messageHandler) {
        MessageHandler messageHandlerJs = new MessageHandler();
        messageHandlerJs.setHandlerType("error");
        messageHandlerJs.setMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE);
        messageHandlerJs.setMessageService(DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE);
        messageHandlerJs.setHandlerStyle(HandlerStyle.RX);
        messageHandlerJs.setHandlerVersion(2);
        messageHandlerJs.setHandler("/js/handler.js");
        messageHandlerJs.setDisableTranslation(false);
        DnpMessageProcessorV2Builder messageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withVertx(localVertx)
                        .withModuleConfig(new JsonObject())
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withJsHandlerInfo(messageHandlerJs)
                        .withScanRecord(createScanRecord(messageHandler))
                        .withApplicationCoordinator(applicationCoordinator)
                        .withPipelineManager(pipelineManager);

        return new DnpNotificationProcessorRxV2(messageProcessorBuilder);
    }

    @TLMessageHandler(
            messageType = "foo:message-type:v1",
            messageService = "foo:message-service:v1"
    )
    private static class MessageHandlerV2 implements TLNotificationMessageHandlerRxV2<TLObject> {

        @Override
        public Single<TLNotificationReturnV2> processMessage(DnpContextRx context,
                                                             SingleMessage<TLObject> message) {
            return Single.just(new TLNotificationReturnV2());
        }
    }
}
