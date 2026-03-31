/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.TimerJsonData;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFRetryableException;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLNotificationMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLNotificationReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ApplicationManagerFetchAppMessageInfoResponseV6;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.Data;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv5.MessageServiceManagerTimerMessagePayloadV5;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.sdk.exceptions.MPFIllegalArgumentException;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MessagePayload;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.reactivex.schedulers.TestScheduler;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.json.Json;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.DEFAULT_MAX_BACKOFF_IN_SECONDS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_TYPE_BYPASS_S3;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.AUTHZ_TOKEN_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_AWS_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_TL_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE_ONE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.EXPECTED_IO_THREAD_PREFIX;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE_BYPASS_S3;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE_PRESIGNED_URL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE_V6;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.IS_RETRYABLE_BY_DEFAULT;
import static com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE;
import static com.tracelink.dnp.sdk.utils.CallStackUtils.MAX_STACK_ENTRIES;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.INVALID_DESTINATION_REGION;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_CLASS_MISSING;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TYPE_OR_PAYLOAD_IS_EMPTY;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TIMER_MESSAGE_TYPE_V6;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for notification message processors
 */
@PrepareForTest({
        JsonSchemaManager.class, DnpBaseMessageProcessorV2.class, MPFErrorHandlingUtil.class
})
@RunWith(PowerMockRunner.class)
public class DnpNotificationProcessorRxV2Test extends MPFTestBaseHelper {
    private ClassLoader classLoader;
    private volatile TLNotificationMessageHandlerRxV2<TLObject> notificationMessageHandlerRx;
    private volatile DnpNotificationProcessorRxV2 dnpNotificationProcessorRx;
    private volatile TLNotificationMessageHandlerRxV2<TLObject> disableTranslateNotificationMessageHandlerRx;
    private volatile DnpNotificationProcessorRxV2 disableTranslateDnpNotificationProcessorRx;
    private volatile TLNotificationMessageHandlerRxV2<MessagePayload> handlerPayloadNotificationMessageHandlerRx;
    private volatile DnpNotificationProcessorRxV2 handlerPayloadDnpNotificationProcessorRx;
    private Message message;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private Message outboundMessage;
    private MPFIntermediateMessageV2 mpfIntermediateMessageOutbound;
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";
    private EventHeaders eventHeaders;
    private TLMessagePipeline pipeline;
    private static ModuleContext moduleContext;
    private static ContextLogger logger;
    private static MPFS3Helper mpfS3Helper;
    private ArgumentCaptor<Message> s3StaticMessageCaptor;
    private ArgumentCaptor<Message> s3TransferMessageCaptor;
    private ArgumentCaptor<SingleMessage<TLObject>> singleMessageCaptor;
    private static TestScheduler testScheduler;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DnpNotificationProcessorRxV2Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
        testScheduler = new TestScheduler();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DnpNotificationProcessorRxV2Test.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV6.class;
        when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();
        var verticleMessenger = new VerticleMessenger(VERTX, moduleContext, logger);
        var metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext,
                verticleMessenger,
                metricRegistry);
        init();
    }

    public void init() {
        super.init();
        notificationMessageHandlerRx = mock(Notification.class);
        DnpContextRx context = mock(DnpContextRx.class);
        logger = UnitTestUtils.createUnitTestLogger(getClass());
        when(context.log()).thenReturn(logger);
        ConfigurationClient configurationClient = mock(ConfigurationClient.class);
        when(configurationClient.getValue(anyString(), anyBoolean(), any(Class.class))).thenReturn(false);
        when(configurationClient.getValue(anyString(), anyLong(), any(Class.class))).thenReturn(DEFAULT_MAX_BACKOFF_IN_SECONDS);
        when(context.configuration()).thenReturn(configurationClient);
        Headers headers = mock(Headers.class);
        eventHeaders = mock(EventHeadersImpl.class);
        MessageHeaders messageHeaders = mock(MessageHeaders.class);
        when(context.headers()).thenReturn(headers);
        when(context.headers().event()).thenReturn(eventHeaders);
        when(context.headers().message()).thenReturn(messageHeaders);
        when(context.headers().event().ownerId()).thenReturn(OWNER_ID);
        TransportClientRx transportClient = mock(TransportClientRx.class);
        EventClientRx eventClient = mock(EventClientRx.class);
        initGetModelObjectTreeMock("src/test/resources/data/mpf/getModeledObjectTree.json", eventClient);
        when(transportClient.events()).thenReturn(eventClient);
        when(context.transport()).thenReturn(transportClient);
        singleMessageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        s3StaticMessageCaptor = ArgumentCaptor.forClass(Message.class);
        s3TransferMessageCaptor = ArgumentCaptor.forClass(Message.class);
        message = MPFBaseUtil.createMockNotificationMessage(logger);
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs)
                .withContextLogger(logger);

        when(messageHeaders.messageType()).thenReturn(message.getMessageType());

        mpfS3Helper = mock(MPFS3Helper.class);
        try {
            whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfS3Helper);
        } catch (Exception e) {
            Assert.fail("MPFS3Helper initialization failed: " + Arrays.toString(e.getStackTrace()));
        }

        when(mpfS3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                        any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        Mockito.when(mpfS3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(), anyString(), anyBoolean()))
                .thenAnswer(invocation -> Single.just(io.vertx.core.json.Json.encode(invocation.getArgument(1))));
        when(mpfS3Helper.saveMPFMessageToS3(s3StaticMessageCaptor.capture(), anyString()))
                .thenAnswer(invocation -> Single.just(invocation.getArgument(1)));
        when(mpfS3Helper.saveMPFMessageToTransferS3(s3TransferMessageCaptor.capture()))
                .thenAnswer(invocation -> {
                    Message message = invocation.getArgument(0);
                    return Single.fromCallable(() -> MPFS3Helper.generateTransferS3KeyForV2Message(message.getMessageProcessingId(),
                            message.getContext().getHeaders().getContext().getOwnerId(), message.getMessageProcessingStartedTime(),
                            message.getContext().getHeaders().getDataspace()));
                });

        Vertx vertx = mock(Vertx.class);
        VertxTracer<TraceMessageOperationInformation, TLOperation> mockedTracer = mock(VertxTracer.class);
        VertxInternal vertxInternal = mock(VertxInternal.class);
        when(vertxInternal.tracer()).thenReturn(mockedTracer);
        when(vertx.getDelegate()).thenReturn(vertxInternal);
        JsonObject moduleConfig = mock(JsonObject.class);
        pipeline = mock(TLMessagePipeline.class);
        when(pipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMaxMessageProcessingTimeInMins(1));
        TLMessagePipelineManager pipelineManager = mock(TLMessagePipelineManager.class);
        when(pipelineManager.getModuleContext()).thenReturn(moduleContext);
        when(pipelineManager.getContextLogger()).thenReturn(logger);
        when(pipelineManager.getMessagePipelines()).thenReturn(Collections.singletonList(pipeline));
        DnpMessageProcessorV2Builder messageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(notificationMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(notificationMessageHandlerRx))
                        .withApplicationCoordinator(applicationCoordinator)
                        .withPipelineManager(pipelineManager);
        dnpNotificationProcessorRx = new DnpNotificationProcessorRxV2(messageProcessorBuilder);
        dnpNotificationProcessorRx = spy(dnpNotificationProcessorRx);

        disableTranslateNotificationMessageHandlerRx = mock(DisableTranslateNotification.class);
        DnpMessageProcessorV2Builder disableTranslateProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(disableTranslateNotificationMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(disableTranslateNotificationMessageHandlerRx))
                        .withApplicationCoordinator(applicationCoordinator)
                        .withPipelineManager(pipelineManager);
        disableTranslateDnpNotificationProcessorRx = new DnpNotificationProcessorRxV2(disableTranslateProcessorBuilder);
        disableTranslateDnpNotificationProcessorRx = spy(disableTranslateDnpNotificationProcessorRx);

        handlerPayloadNotificationMessageHandlerRx = spy(HandlerPayloadNotification.class);
        DnpMessageProcessorV2Builder handlerPayloadProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(handlerPayloadNotificationMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(handlerPayloadNotificationMessageHandlerRx))
                        .withPipelineManager(pipelineManager);
        handlerPayloadDnpNotificationProcessorRx = new DnpNotificationProcessorRxV2(handlerPayloadProcessorBuilder);
        handlerPayloadDnpNotificationProcessorRx = spy(handlerPayloadDnpNotificationProcessorRx);

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());
        initTLBuilderMock(context, mpfIntermediateMessage);
        initTranslationMocks(message, context, logger);
    }

    @Test
    public void handlerPayloadDecodeTest() {
        handlerPayloadDnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<SingleMessage<MessagePayload>> messageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        verify(handlerPayloadNotificationMessageHandlerRx, times(1)).processMessage(any(DnpContextRx.class),
                messageCaptor.capture());
        SingleMessage<MessagePayload> messageToProcess = messageCaptor.getValue();
        assertEquals(messageToProcess.getPayload().getClass(), MessagePayload.class);
    }

    @Test
    public void handlerPayloadDecodeFallbackTest() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        tlFactMessage.setPayload(new MessagePayload());
        returnSuccess.setFactList(List.of(tlFactMessage));

        when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(notificationMessageHandlerRx, times(1)).processMessage(any(DnpContextRx.class),
                singleMessageCaptor.capture());
        SingleMessage<TLObject> messageToProcess = singleMessageCaptor.getValue();
        assertEquals(messageToProcess.getPayload().getClass(), ApplicationManagerFetchAppMessageInfoResponseV6.class);
    }

    @Test
    public void notificationPositiveTest1() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        tlFactMessage.setPayload(new MessagePayload());
        returnSuccess.setFactList(List.of(tlFactMessage));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> mpfIntermediateMessage.getMessage().getMessageProcessingId()
                        .equals(((Message) val.get(0)).getParentProcessingId()))
                .assertValue(val -> !((Message) val.get(0)).isBypassS3());
        verify(notificationMessageHandlerRx, times(1)).processMessage(any(), any());
    }

    @Test
    public void notificationPositiveTestPublishBypassS3() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE_BYPASS_S3);
        tlFactMessage.setPayload(new MessagePayload());
        returnSuccess.setFactList(List.of(tlFactMessage));
        returnSuccess.withRequest(new TLRequestMessageV2()
                .withPayload(new MessagePayload())
                .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                .withMessageType(ACTIVITY_MESSAGE_TYPE_BYPASS_S3));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> mpfIntermediateMessage.getMessage().getMessageProcessingId()
                        .equals(((Message) val.get(0)).getParentProcessingId()))
                .assertValue(val -> ((Message) val.get(0)).isBypassS3())
                .assertValue(val -> ((Message) val.get(0)).getMessageType().equals(FACT_MESSAGE_TYPE_BYPASS_S3))
                .assertValue(val -> !((Message) val.get(1)).isBypassS3())
                .assertValue(val -> ((Message) val.get(1)).getMessageType().equals(ACTIVITY_MESSAGE_TYPE_BYPASS_S3));
        verify(notificationMessageHandlerRx, times(1)).processMessage(any(), any());
    }

    @Test
    public void notificationPositiveTagFilesTest() {
        String factTagFile = "factTagFile";
        String requestTagFile = "requestTagFile";
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        tlFactMessage.setPayload(new MessagePayload());
        tlFactMessage.setMessageOptions(new MessageOptions().withMpfS3TagFile(new MPFS3TagFile()
                .withS3Key(factTagFile).withS3TypeEnum(S3TypeEnum.STATIC)));
        returnSuccess.setFactList(List.of(tlFactMessage));

        returnSuccess.withRequest(new TLRequestMessageV2()
                .withMessageType(ACTIVITY_MESSAGE_TYPE)
                .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                .withPayload(new MessagePayload())
                .withMessageOptions(new MessageOptions().withMpfS3TagFile(new MPFS3TagFile()
                        .withS3Key(requestTagFile).withS3TypeEnum(S3TypeEnum.DYNAMIC).withShouldAppendTag(true))));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .doOnSuccess(messages -> {
                    assertEquals(2, messages.size());
                    Message request = (Message) messages.get(1);
                    assertEquals(requestTagFile, request.getMpfS3TagFile().getS3Key());
                    assertEquals(S3TypeEnum.DYNAMIC, request.getMpfS3TagFile().getS3TypeEnum());
                    assertTrue(request.getMpfS3TagFile().isShouldAppendTag());

                    Message fact = (Message) messages.get(0);
                    assertEquals(factTagFile, fact.getMpfS3TagFile().getS3Key());
                    assertEquals(S3TypeEnum.STATIC, fact.getMpfS3TagFile().getS3TypeEnum());
                    assertFalse(fact.getMpfS3TagFile().isShouldAppendTag());
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(notificationMessageHandlerRx, times(1)).processMessage(any(), any());
    }

    @Test
    public void notificationThreadTest() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        tlFactMessage.setPayload(new MessagePayload());
        returnSuccess.setFactList(List.of(tlFactMessage));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess)
                        .subscribeOn(Schedulers.single()));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .doOnSuccess(ign -> assertTrue(Thread.currentThread().getName().startsWith(EXPECTED_IO_THREAD_PREFIX)))
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> mpfIntermediateMessage.getMessage().getMessageProcessingId()
                        .equals(((Message) val.get(0)).getParentProcessingId()));
        verify(notificationMessageHandlerRx, times(1)).processMessage(any(), any());
    }

    @Test
    public void notificationPositiveNullStackTest() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        tlFactMessage.setPayload(new MessagePayload());
        returnSuccess.setFactList(List.of(tlFactMessage));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        mpfIntermediateMessage.getMessage().getContext().getHeaders().setStack(null);

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> mpfIntermediateMessage.getMessage().getMessageProcessingId()
                        .equals(((Message) val.get(0)).getParentProcessingId()))
                .assertValue(val -> 1 == ((Message) val.get(0)).getContext().getHeaders().getStack().size())
                .assertValue(val -> "local|application-manager|ammodule|app-name:fact:v1|app-name:fact-service:v1"
                        .equals(((Message) val.get(0)).getContext().getHeaders().getStack().get("0")));
        verify(notificationMessageHandlerRx, times(1)).processMessage(any(), any());
    }

    @Test
    public void notificationTestNoMessageClass() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE_NO_MESSAGE_CLASS);
        tlFactMessage.setPayload(new MessagePayload());
        returnSuccess.setFactList(List.of(tlFactMessage));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage(String.format(MESSAGE_CLASS_MISSING,
                        MPFBaseUtil.FACT_MESSAGE_TYPE_NO_MESSAGE_CLASS));
    }

    @Test
    public void notificationTimeoutTest() {
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);

        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        tlFactMessage.setPayload(new MessagePayload());
        returnSuccess.setFactList(List.of(tlFactMessage));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                        .thenAnswer(inv -> Completable.fromAction(() -> testScheduler.advanceTimeBy(2, TimeUnit.MINUTES))
                                .andThen(Single.fromCallable(() -> returnSuccess)));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .doOnSuccess(this::validateRetryTimer)
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(notificationMessageHandlerRx, times(1)).processMessage(any(), any());
        RxJavaPlugins.setIoSchedulerHandler(null);
    }

    @Test
    public void notificationParallelConsumerTimeoutTest() {
        when(pipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMaxMessageProcessingTimeInMins(5)
                .withIsParallelConsumerEnabled(true)
                .withParallelConsumer(new ParallelConsumer()
                        .withMaxMessageProcessingTimeInMins(1)));
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);

        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        tlFactMessage.setPayload(new MessagePayload());
        returnSuccess.setFactList(List.of(tlFactMessage));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenAnswer(inv -> Completable.fromAction(() -> testScheduler.advanceTimeBy(2, TimeUnit.MINUTES))
                        .andThen(Single.fromCallable(() -> returnSuccess)));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .doOnSuccess(this::validateRetryTimer)
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(notificationMessageHandlerRx, times(1)).processMessage(any(), any());
        RxJavaPlugins.setIoSchedulerHandler(null);
    }

    @Test
    public void notificationRetryableTimeoutTest() {
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);

        moduleContext.getConfigMap().put(IS_RETRYABLE_BY_DEFAULT, true);

        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        tlFactMessage.setPayload(new MessagePayload());
        returnSuccess.setFactList(List.of(tlFactMessage));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenAnswer(inv -> Completable.fromAction(() -> testScheduler.advanceTimeBy(2, TimeUnit.MINUTES))
                        .andThen(Single.fromCallable(() -> returnSuccess)));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE_V6));
        verify(notificationMessageHandlerRx, times(1)).processMessage(any(), any());
        RxJavaPlugins.setIoSchedulerHandler(null);
    }

    @Test
    public void notificationPositiveTestAppS3() throws Exception {
        Class clazz = ForwardingOutboundMpfMessageV1.class;
        when(classLoader.loadClass(anyString())).thenReturn(clazz);

        Message forwardingMessage = MPFBaseUtil.createMockDeciderMessage(logger);
        ForwardingOutboundMpfMessageV1 forwardingMessagePayload = new ForwardingOutboundMpfMessageV1();
        forwardingMessagePayload.setData(
                new Data()
                        .withDestinationTLRegion(OTHER_REGION)
                        .withAppS3Message(com.tracelink.dnp.utils.parser.Json.encode(forwardingMessage).get())
        );

        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        tlFactMessage.setMessageType(FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE);
        tlFactMessage.setPayload(new ForwardingOutboundMpfMessageV1().withData(
                new Data()
                        .withDestinationTLRegion(OTHER_REGION)
                        .withAppS3Message(Json.encode(forwardingMessage))
        ));
        returnSuccess.setFactList(List.of(tlFactMessage));

        outboundMessage = MPFBaseUtil.createMockNotificationMultiRegionMessage(logger, message,
                new ForwardingOutboundMpfMessageV1().withData(
                        new Data().withDestinationTLRegion(OTHER_REGION).withAppS3Message(Json.encode(forwardingMessage))
                ));
        mpfIntermediateMessageOutbound = new MPFIntermediateMessageV2(outboundMessage, contextReqs)
                .withContextLogger(logger);

        when(notificationMessageHandlerRx.processMessage(any(), singleMessageCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessageOutbound, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        SingleMessage<TLObject> processedMessage = singleMessageCaptor.getValue();

        verify(mpfS3Helper, never()).generatePresignedUrlTransfer(anyString());
        assertNull(((ForwardingOutboundMpfMessageV1) processedMessage.getPayload())
                .getData().getPresignedS3MessageFile());
        assertEquals(forwardingMessage.getMessageProcessingId(),
                com.tracelink.dnp.utils.parser.Json.decodeValue(((ForwardingOutboundMpfMessageV1) processedMessage
                        .getPayload()).getData().getAppS3Message(), Message.class).get().getMessageProcessingId());
    }

    @Test
    public void notificationPositiveTestPresignedS3MessageFile() throws Exception {
        Class clazz = ForwardingOutboundMpfMessageV1.class;
        when(classLoader.loadClass(anyString())).thenReturn(clazz);

        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        tlFactMessage.setMessageType(FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE);
        tlFactMessage.setPayload(new ForwardingOutboundMpfMessageV1().withData(
                new Data()
                        .withDestinationTLRegion(OTHER_REGION)
                        .withPresignedS3MessageFile("S3msg")
        ));
        returnSuccess.setFactList(List.of(tlFactMessage));

        outboundMessage = MPFBaseUtil.createMockNotificationMultiRegionMessage(logger, message,
                new ForwardingOutboundMpfMessageV1().withData(
                        new Data().withDestinationTLRegion(OTHER_REGION).withPresignedS3MessageFile("S3MessageFile")
                ));
        mpfIntermediateMessageOutbound = new MPFIntermediateMessageV2(outboundMessage, contextReqs)
                .withContextLogger(logger);

        String presignedS3MessageFile = "presignedS3MessageFile";

        when(mpfS3Helper.generatePresignedUrlTransfer(any())).thenReturn(Single.just(presignedS3MessageFile));

        when(notificationMessageHandlerRx.processMessage(any(), singleMessageCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));
        Mockito.when(mpfS3Helper.putObjectAsBytes(anyString(), any(), any(S3TypeEnum.class)))
                .thenReturn(Completable.complete());
        Mockito.when(mpfS3Helper.getMPFMessageFromS3Transfer(anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(message)));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessageOutbound, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        SingleMessage<TLObject> processedMessage = singleMessageCaptor.getValue();

        verify(mpfS3Helper, times(1)).generatePresignedUrlTransfer(
                ArgumentMatchers.eq("S3MessageFile"));
        assertEquals(presignedS3MessageFile, ((ForwardingOutboundMpfMessageV1) processedMessage.getPayload())
                .getData().getPresignedS3MessageFile());
    }

    @Test
    public void deciderPositivePresignedUrlTest() {
        try {
            Class clazz = PresignedUrlTestClass.class;
            when(classLoader.loadClass(anyString())).thenReturn(clazz);
        } catch (Exception exception) {
            fail("Failed to mock pre-signed url test class loader");
        }
        PresignedUrlTestClass presignedUrlPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        String mpfS3Payload = com.tracelink.dnp.utils.parser.Json
                .encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location")).get();
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(presignedUrlPayload))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(presignedUrlPayload))
                .withTimer(new TLTimerMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withTimerName("testPresignedUrlTimer1")
                        .withMsUntilExecute(1000)
                        .withRecurInterval(1)
                        .withRecurIntervalType(TimeUnit.DAYS)
                        .withPayload(presignedUrlPayload))
                .withTimer(new TLTimerMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE)
                        .withTimerName("testPresignedUrlTimer2")
                        .withMsUntilExecute(1000)
                        .withPayload(presignedUrlPayload));

        PowerMockito.when(mpfS3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                anyString(), anyBoolean())).thenReturn(Single.just(Json.encode(presignedUrlPayload)));
        ArgumentCaptor<SingleMessage<TLObject>> singleMessageCaptor =
                ArgumentCaptor.forClass(SingleMessage.class);
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), singleMessageCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));

        PowerMockito.when(mpfS3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());

        mpfIntermediateMessage.getMessage().setPayload(mpfS3Payload);
        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> mpfIntermediateMessage.getMessage().getMessageProcessingId().equals(((Message) val.get(0)).getParentProcessingId()))
                .assertValue(val -> mpfIntermediateMessage.getMessage().getMessageProcessingId().equals(((Message) val.get(1)).getParentProcessingId()))
                .assertValue(val -> mpfIntermediateMessage.getMessage().getMessageProcessingId().equals(((Message) val.get(2)).getParentProcessingId()))
                .assertValue(val -> ((Message) val.get(2)).getPayload().contains(mpfIntermediateMessage.getMessage().getMessageProcessingId()))
                .assertValue(val -> mpfIntermediateMessage.getMessage().getMessageProcessingId().equals(((Message) val.get(3)).getParentProcessingId()))
                .assertValue(val -> ((Message) val.get(3)).getPayload().contains(mpfIntermediateMessage.getMessage().getMessageProcessingId()));


        verify(mpfS3Helper, times(4)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        verify(mpfS3Helper, times(1)).generatePresignedUrlsFromMPFS3Location(anyList(),
                eq(com.tracelink.dnp.utils.parser.Json.convertValue(Json.decodeValue(mpfS3Payload, GenericTLObject.class),
                                TypeReferences.MAP_STRING_OBJECT).get()),
                anyString(), anyBoolean());
    }

    @Test
    public void notificationPositiveTest_legacyMessage() {
        Message legacyMessage = MPFBaseUtil.createMockLegacyMessage(message);
        MPFIntermediateMessageV2 legacyIntermediateMessage = new MPFIntermediateMessageV2(legacyMessage, contextReqs)
                .withContextLogger(logger);
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        tlFactMessage.setPayload(new MessagePayload());
        returnSuccess.setFactList(List.of(tlFactMessage));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(legacyIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void notificationSetProcessNetworkIdPositiveTest() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        tlFactMessage.setPayload(new MessagePayload());
        String pnwId = "testPnwId";
        tlFactMessage.withMessageOptions(
                new MessageOptions().withHeadersOverride(new EventClientRx.HeadersOverride()
                        .withProcessNetworkId(pnwId))
                        .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                .withPartitionGroupName(PARTITION_GROUP_NAME)
                                .withFailOnInvalidPartitionGroup(true)
                                .withPartitionKey(PARTITION_KEY)));
        returnSuccess.setFactList(List.of(tlFactMessage));

        when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> PARTITION_GROUP_NAME
                        .equals(((Message) value.get(0)).getPartitionGroupConfiguration().getPartitionGroupName()))
                .assertValue(value -> PARTITION_KEY
                        .equals(((Message) value.get(0)).getPartitionGroupConfiguration().getPartitionKey()))
                .assertValue(value -> ((Message) value.get(0)).getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup())
                .assertValue(value -> pnwId.equals(((Message) value.get(0)).getContext().getHeaders().getProcessNetworkId()));
    }

    @Test
    public void notificationPositiveTest12() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();

        TLRequestMessageV2 startProcessingMessage = new TLRequestMessageV2();
        startProcessingMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        startProcessingMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE);
        startProcessingMessage.setPayload(new MessagePayload());
        returnSuccess.setRequestList(List.of(startProcessingMessage));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 0);
    }

    @Test
    public void notificationPositiveUpdateContextTest() {
        when(eventHeaders.ownerId()).thenReturn(OWNER_ID_2);
        when(eventHeaders.contextualOwner()).thenReturn(OWNER_ID_2);
        when(((CoreHeadersImpl) eventHeaders).getAuthZToken()).thenReturn(AUTHZ_TOKEN_2);

        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 0)
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContext()
                        .getAuthzToken().equals(AUTHZ_TOKEN_2))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContextualOwner()
                        .equals(OWNER_ID_2))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContext()
                        .getOwnerId().equals(OWNER_ID_2));
    }

    @Test
    public void notificationSendRequestWithMessageOptionsTest() {
        String pnwId = "testPnwId";
        int maxRetries = 7;
        int parkAndBackoff = 1234;
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(new MessageOptions()
                                .withRetrialConfiguration(new MessageRetrialConfiguration()
                                        .withMaxRetryCount(maxRetries)
                                        .withParkBackOffInSeconds(parkAndBackoff))
                                .withHeadersOverride(new EventClientRx.HeadersOverride().withProcessNetworkId(pnwId))
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME)
                                        .withPartitionKey(PARTITION_KEY))));

        when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> PARTITION_GROUP_NAME
                        .equals(((Message) value.get(0)).getPartitionGroupConfiguration().getPartitionGroupName()))
                .assertValue(value -> PARTITION_KEY
                        .equals(((Message) value.get(0)).getPartitionGroupConfiguration().getPartitionKey()))
                .assertValue(value -> !((Message) value.get(0)).getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup())
                .assertValue(value -> pnwId.equals(((Message) value.get(0)).getContext().getHeaders().getProcessNetworkId()))
                .assertValue(value -> maxRetries == ((Message) value.get(0)).getRetrialConfiguration().getMaxRetryCount())
                .assertValue(value -> parkAndBackoff == ((Message) value.get(0)).getRetrialConfiguration().getParkBackOffInSeconds());
    }

    @Test
    public void notificationPublishMultiRegionFactTest() {
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(new AdminMessageOptions().withDestinationRegion(CURRENT_TL_REGION)))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> 2 == value.size())
                .assertValue(value -> DECIDER_MESSAGE_SERVICE_ONE.equals(((Message) value.get(0)).getMessageService()))
                .assertValue(value -> FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE
                        .equals(((Message) value.get(1)).getMessageType()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(1)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(1)).getOriginatingTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> FACT_MESSAGE_TYPE.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getMessageType()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getOriginatingTLRegion()))
                .assertValue(value -> s3StaticMessageCaptor.getValue().getMessageProcessingId().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getMessageProcessingId()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(1)).getPayload()).getData().getDestinationTLRegion()))
                .assertValue(value -> StringUtils.isBlank(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(1)).getPayload()).getData().getPresignedS3MessageFile()));
        verify(mpfS3Helper, times(1)).saveMPFMessageToS3(any(Message.class),
                eq(s3StaticMessageCaptor.getValue().getS3MessageKey()));
        verify(mpfS3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
    }

    @Test
    public void notificationSendMultiRegionRequestTest() {
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload()));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> 2 == value.size())
                .assertValue(value -> FACT_MESSAGE_TYPE.equals(((Message) value.get(0)).getMessageType()))
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE
                        .equals(((Message) value.get(1)).getMessageType()))
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE
                        .equals(((Message) value.get(1)).getMessageService()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(1)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(1)).getOriginatingTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> DECIDER_MESSAGE_TYPE.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getMessageType()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getOriginatingTLRegion()))
                .assertValue(value -> s3StaticMessageCaptor.getValue().getMessageProcessingId().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getMessageProcessingId()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(1)).getPayload()).getData().getDestinationTLRegion()))
                .assertValue(value -> StringUtils.isBlank(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(1)).getPayload()).getData().getPresignedS3MessageFile()));
        verify(mpfS3Helper, times(1)).saveMPFMessageToS3(any(Message.class),
                eq(s3StaticMessageCaptor.getValue().getS3MessageKey()));
        verify(mpfS3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
    }

    @Test
    public void notificationSendMultiRegionRequestTest_unavailableRegionUtils() {
        mockUnavailableRegionUtils();
        message.setDestinationTLRegion(null);
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(CURRENT_TL_REGION);
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload()));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> 2 == value.size())
                .assertValue(value -> FACT_MESSAGE_TYPE.equals(((Message) value.get(0)).getMessageType()))
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE
                        .equals(((Message) value.get(1)).getMessageType()))
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE
                        .equals(((Message) value.get(1)).getMessageService()))
                .assertValue(value -> Objects.isNull(((Message) value.get(1)).getDestinationTLRegion()))
                .assertValue(value -> Objects.isNull(((Message) value.get(1)).getOriginatingTLRegion()))
                .assertValue(value -> Objects.isNull(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> Objects.isNull(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> DECIDER_MESSAGE_TYPE.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getMessageType()))
                .assertValue(value -> CURRENT_TL_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getDestinationTLRegion()))
                .assertValue(value -> Objects.isNull(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getOriginatingTLRegion()))
                .assertValue(value -> s3StaticMessageCaptor.getValue().getMessageProcessingId().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getMessageProcessingId()))
                .assertValue(value -> CURRENT_TL_REGION.equals(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(1)).getPayload()).getData().getDestinationTLRegion()))
                .assertValue(value -> StringUtils.isBlank(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(1)).getPayload()).getData().getPresignedS3MessageFile()));
        verify(mpfS3Helper, times(1)).saveMPFMessageToS3(any(Message.class),
                eq(s3StaticMessageCaptor.getValue().getS3MessageKey()));
        verify(mpfS3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
    }

    @Test
    public void notificationSendLargeMultiRegionMessagesTest() {
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions))
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()
                                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                        .withMessageOptions(messageOptions))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE_PRESIGNED_URL)
                        .withPayload(MPFBaseUtil.createMockTlObjectWithPresignedUrls(null)
                                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                        .withMessageOptions(messageOptions));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> 4 == value.size())
                .assertValue(value -> value.stream().map(message -> (Message) message)
                        .allMatch(message -> CURRENT_TL_REGION.equals(message.getDestinationTLRegion())
                                && CURRENT_TL_REGION.equals(message.getOriginatingTLRegion())))
                .assertValue(value -> 2 == value.stream().map(message -> (Message) message)
                        .filter(message -> message.getMessageType().equals(FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE))
                        .count())
                .assertValue(value -> 2 == value.stream().map(message -> (Message) message)
                        .filter(message -> message.getMessageType().equals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE))
                        .count())
                .assertValue(value -> value.stream()
                        .map(message -> MPFBaseUtil.decodeOutboundPayload(((Message) message).getPayload()))
                        .allMatch(outboundPayload ->
                                OTHER_REGION.equals(outboundPayload.getData().getDestinationTLRegion())))
                .assertValue(value -> 2 == value.stream()
                        .map(message -> MPFBaseUtil.decodeOutboundPayload(((Message) message).getPayload()))
                        .filter(outboundPayload ->
                                StringUtils.isNotBlank(outboundPayload.getData().getAppS3Message()))
                        .count())
                .assertValue(value -> 2 == value.stream()
                        .map(message -> MPFBaseUtil.decodeOutboundPayload(((Message) message).getPayload()))
                        .filter(outboundPayload ->
                                StringUtils.isNotBlank(outboundPayload.getData().getPresignedS3MessageFile()))
                        .count());
        verify(mpfS3Helper, times(4)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(2)).saveMPFMessageToTransferS3(any(Message.class));
        List<Message> largeMultiRegionMessages = s3TransferMessageCaptor.getAllValues();
        assertEquals(2, largeMultiRegionMessages.size());
        assertTrue(largeMultiRegionMessages.stream().map(Message::getMessageType).collect(Collectors.toSet())
                .containsAll(Set.of(FACT_MESSAGE_TYPE_PRESIGNED_URL, ACTIVITY_MESSAGE_TYPE)));
    }

    @Test
    public void invalidDestinationRegionTest() {
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(CURRENT_AWS_REGION);
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                        .assertFailureAndMessage(MPFIllegalArgumentException.class, String.format(INVALID_DESTINATION_REGION, "us-east-1"));
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class),
                anyString());
        verify(mpfS3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
    }

    @Test
    public void deciderResponseInvalidMultiRegionResponseTest() {
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage("Invalid messageType " + DECIDER_RESPONSE_MESSAGE_TYPE + " for sending request.");
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class),
                anyString());
        verify(mpfS3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
    }

    @Test
    public void deciderResponseMultiRegionFactTest_failedS3Save() {
        String errorMessage = "expected error";
        when(mpfS3Helper.saveMPFMessageToTransferS3(any(Message.class)))
                .thenReturn(Single.error(new RuntimeException(errorMessage)));
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2()
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload()
                                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                        .withMessageOptions(messageOptions));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .doOnSuccess(this::validateRetryTimer)
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(mpfS3Helper, times(4)).saveMPFMessageToS3(any(Message.class),
                anyString());
        verify(mpfS3Helper, times(4)).saveMPFMessageToTransferS3(any(Message.class));
    }

    @Test
    public void timerMessageCreateSuccessTest1() {

        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();

        TLTimerMessageV2 timerMessage = new TLTimerMessageV2();
        timerMessage.setTimerName("TimerCreateTest");
        timerMessage.setMsUntilExecute(2000);
        timerMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);

        TLTimerMessageV2 timerMessage2 = new TLTimerMessageV2();
        timerMessage2.setTimerName("TimerCreateTest");
        timerMessage2.setMsUntilExecute(2000);
        timerMessage2.setMessageOptions(new AdminMessageOptions().withDestinationRegion(OTHER_REGION));
        timerMessage2.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);

        timerMessage.setPayload(new MessagePayload());
        timerMessage2.setPayload(new MessagePayload());

        List<TLTimerMessageV2> timerList  = new ArrayList<>();
        timerList.add(timerMessage);
        timerList.add(timerMessage2);
        returnSuccess.setTimerList(timerList);

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> (value.size() == 2))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageType(),
                        MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(value -> StringUtils.contains(((Message) value.get(1)).getMessageType(),
                        MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(1)).getOriginatingTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(1)).getOriginatingTLRegion()))
                .assertValue(value -> {
                    TimerJsonData jsonData = Json.decodeValue(MPFBaseUtil.decodeSubmitTimerPayloadV5(((Message) value.get(1))
                            .getPayload()).getData().getJsonBlob(), TimerJsonData.class);
                    return OTHER_REGION.equals(jsonData.getDestinationRegion());
                });
    }

    @Test
    public void notificationTranslatePositiveTest() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();

        TLRequestMessageV2 startProcessingMessage = new TLRequestMessageV2();
        startProcessingMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        startProcessingMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        startProcessingMessage.setPayload(messagePayload);
        returnSuccess.setRequestList(List.of(startProcessingMessage));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getPayload(), "hello apt"));

    }

    @Test
    public void disableTranslateFlagTest() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();

        TLRequestMessageV2 startProcessingMessage = new TLRequestMessageV2();
        startProcessingMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        startProcessingMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        startProcessingMessage.setPayload(messagePayload);
        returnSuccess.setRequestList(List.of(startProcessingMessage));

        Mockito.when(disableTranslateNotificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        disableTranslateDnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getPayload(), k1));

    }

    @Test
    public void invalidFactFailureTest() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        returnSuccess.setFactList(List.of(tlFactMessage));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFIllegalArgumentException.class, MESSAGE_TYPE_OR_PAYLOAD_IS_EMPTY);
    }

    @Test
    public void invalidRecurIntervalTypeTimerFailureTest() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();

        TLTimerMessageV2 timerMessage = new TLTimerMessageV2();
        timerMessage.setTimerName("TimerCreateTest");
        timerMessage.setMsUntilExecute(2000);
        timerMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        timerMessage.setRecurIntervalType(TimeUnit.valueOf("MICROSECONDS"));
        timerMessage.setPayload(new MessagePayload());
        List<TLTimerMessageV2> timerList  = new ArrayList<>();
        timerList.add(timerMessage);
        returnSuccess.setTimerList(timerList);
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class);
    }

    @Test
    public void invalidRecurIntervalTimerFailureTest() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();

        TLTimerMessageV2 timerMessage = new TLTimerMessageV2();
        timerMessage.setTimerName("TimerCreateTest");
        timerMessage.setMsUntilExecute(2000);
        timerMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        timerMessage.setRecurIntervalType(TimeUnit.valueOf("DAYS"));
        timerMessage.setRecurInterval(-1);
        timerMessage.setPayload(new MessagePayload());

        List<TLTimerMessageV2> timerList  = new ArrayList<>();
        timerList.add(timerMessage);
        returnSuccess.setTimerList(timerList);
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class);
    }

    @Test
    public void invalidRequestFailureTest() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        returnSuccess.setRequestList(List.of(requestMessage));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFIllegalArgumentException.class, "messageType on outgoing request is empty");
    }

    @Test
    public void invalidRequestFailureTest2() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.FACT_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setRequestList(List.of(requestMessage));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class);
    }

    @Test
    public void notificationInvalidPresignedUrlFailureTest() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(originalPayload))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(originalPayload));

        when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        PowerMockito.when(mpfS3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                        anyString(), any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.error(new MPFBadRequestException("Failed to copy presigned url field")));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage("Failed to copy presigned url field");

        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        verify(notificationMessageHandlerRx, times(1)).processMessage(any(), any());
    }

    @Test
    public void notificationRetryablePresignedUrlFailureTest() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(originalPayload))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(originalPayload));

        when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        PowerMockito.when(mpfS3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                        anyString(), any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.error(new RetryableException("Failed to copy presigned url field")))
                .thenReturn(Completable.error(new RetryableException("Failed to copy presigned url field")))
                .thenReturn(Completable.error(new RetryableException("Failed to copy presigned url field")))
                .thenReturn(Completable.error(new RetryableException("Failed to copy presigned url field")))
                .thenReturn(Completable.complete());

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> ((Message) val.get(0)).getMessageType()
                        .equals(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE_V6));
        // 1 initial, 3 in-pod retries, 1 when sending timer for retry
        verify(mpfS3Helper, times(5)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        verify(notificationMessageHandlerRx, times(4)).processMessage(any(), any());
    }

    @Test
    public void transientExceptionFailureTestOld() {
        when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException("Expected")));
        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(notificationMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                .processMessage(any(), any());
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void transientExceptionRetryTest() {
        when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new RetryableException("Expected")));
        String expectedEntry = "local|application-manager|ammodule|app-name:fact:v1|app-name:fact-service:v1";
        Map<String, Object> originalStack = new HashMap<>(mpfIntermediateMessage.getMessage().getContext().getHeaders().getStack());
        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> {
                    Message timerMessage = (Message) val.get(0);
                    MessageServiceManagerTimerMessagePayloadV5 payload = Json.decodeValue(timerMessage.getPayload(),
                            MessageServiceManagerTimerMessagePayloadV5.class);
                    TimerJsonData timerJsonData = Json.decodeValue(payload.getData().getJsonBlob(), TimerJsonData.class);
                    Map<String, Object> headerStack = com.tracelink.dnp.utils.parser.Json.decodeValue(timerJsonData.getHeaderStack(),
                            TypeReferences.MAP_STRING_OBJECT).orElse(new HashMap<>());
                    assertEquals(originalStack, headerStack);
                    return true;
                });
        verify(notificationMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                .processMessage(any(), any());
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));

        DnpActivityProcessorRxV2Test.assertMessageHandlerTimerCounter(notificationMessageHandlerRx.getClass(),
                DnpActivityProcessorRxV2Test.SMALL_SIZE_BUCKET, true, 4, moduleContext);
        assertEquals(MAX_STACK_ENTRIES, mpfIntermediateMessage.getMessage().getContext().getHeaders().getStack().size());
        assertEquals(expectedEntry, mpfIntermediateMessage.getMessage().getContext().getHeaders().getStack().get("9"));
        assertEquals(1, mpfIntermediateMessage.getMessage().getContext().getHeaders().getStack().values().stream()
                .filter(expectedEntry::equals).count());
    }

    @Test
    public void transientExceptionRetryPresignedUrlTest() {
        try {
            Class clazz = PresignedUrlTestClass.class;
            when(classLoader.loadClass(anyString())).thenReturn(clazz);
        } catch (Exception exception) {
            fail("Failed to mock pre-signed url test class loader");
        }
        String mpfS3Payload = com.tracelink.dnp.utils.parser.Json
                .encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location")).get();
        when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new RetryableException("Expected")));
        List<PresignedUrlTestClass> mockPresignedUrlPayloads =
                MPFBaseUtil.createMockTlObjectsWithPresignedUrls(EnvironmentUtils.getMessageRetries() + 1);
        PowerMockito.when(mpfS3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                anyString(), anyBoolean()))
                .thenReturn(Single.just(Json.encode(mockPresignedUrlPayloads.get(0))))
                .thenReturn(Single.just(Json.encode(mockPresignedUrlPayloads.get(1))))
                .thenReturn(Single.just(Json.encode(mockPresignedUrlPayloads.get(2))))
                .thenReturn(Single.just(Json.encode(mockPresignedUrlPayloads.get(3))));
        mpfIntermediateMessage.getMessage().setPayload(mpfS3Payload);
        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(notificationMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                .processMessage(any(), singleMessageCaptor.capture());
        verify(mpfS3Helper, times(EnvironmentUtils.getMessageRetries() + 1))
                .generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(), anyString(), anyBoolean());
        assertEquals(singleMessageCaptor.getAllValues().stream().map(SingleMessage::getPayload)
                .collect(Collectors.toList()), mockPresignedUrlPayloads);
        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void permanentExceptionRetryTest() {

        when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFBadRequestException("Permanent Exception", new HashMap<>())));
        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class);
        verify(notificationMessageHandlerRx, times(1))
                .processMessage(any(), any());
    }

    @Test
    public void handlerThrowExceptionFailureTest() {
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .doOnSuccess(this::validateRetryTimer)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        Mockito.verify(notificationMessageHandlerRx, times(4))
                .processMessage(any(), any());
    }

    @TLMessageHandler(
            messageType = "app-name:notification:v1",
            messageService = "app-name:notification-service:v1"
    )
    public static class Notification implements TLNotificationMessageHandlerRxV2<TLObject> {

        @Override
        public Single<TLNotificationReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                             SingleMessage<TLObject> payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app-name:notification:v1",
            messageService = "app-name:notification-service:v1",
            disableTranslation = true
    )
    public static class DisableTranslateNotification implements TLNotificationMessageHandlerRxV2<TLObject> {

        @Override
        public Single<TLNotificationReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                                  SingleMessage<TLObject> payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app-name:notification:v1",
            messageService = "app-name:notification-service:v1"
    )
    public static class HandlerPayloadNotification implements TLNotificationMessageHandlerRxV2<MessagePayload> {

        @Override
        public Single<TLNotificationReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                             SingleMessage<MessagePayload> payload) {
            MessagePayload payload1 = payload.getPayload();
            return Single.just(new TLNotificationReturnV2());
        }
    }

    private void validateRetryTimer(List<MPFPayloadBase> messages) {
        assertEquals(1, messages.size());
        assertEquals(TIMER_MESSAGE_TYPE_V6, ((Message) messages.get(0)).getMessageType());
        MessageServiceManagerTimerMessagePayloadV5 timerPayload = Json.decodeValue(((Message) messages.get(0)).getPayload(),
                MessageServiceManagerTimerMessagePayloadV5.class);
        assertEquals(FACT_MESSAGE_TYPE, timerPayload.getData().getMessageType());
    }
}
