/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.s3details.MessageHistoryEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.MessageS3Detail;
import com.tracelink.dnp.adminutils.mpf.message.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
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
import com.tracelink.dnp.api.exceptions.NonRetryableException;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLActivityMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLActivityReturnV2;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ApplicationManagerFetchAppMessageInfoResponseV6;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.Data;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.sdk.exceptions.MPFIllegalArgumentException;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MessagePayload;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MetricUtils;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.reactivex.schedulers.TestScheduler;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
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
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2.TAG_FILE_S3_KEY_IS_BLANK;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE_NO_MESSAGE_CLASS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.AUTHZ_TOKEN;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_TL_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.EXPECTED_IO_THREAD_PREFIX;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_KEY2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.SERVICE_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.STACK_ENTRY_MP_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeOutboundPayload;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.IS_RETRYABLE_BY_DEFAULT;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.MPF_NON_RETRYABLE_EXCEPTIONS;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_SIZE_RANGE_CONFIG_KEY;
import static com.tracelink.dnp.sdk.utils.CallStackUtils.MAX_STACK_ENTRIES;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.EXPECTED_TIMEOUT_ERROR_MESSAGE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_CLASS_MISSING;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;
import static org.powermock.api.mockito.PowerMockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@PrepareForTest({
        ClassLoader.class, JsonSchemaManager.class, MPFErrorHandlingUtil.class
})
@RunWith(PowerMockRunner.class)
public class DnpActivityProcessorRxV2Test extends MPFTestBaseHelper {
    private volatile TLActivityMessageHandlerRxV2<TLObject> activityMessageHandlerRx;
    private volatile DnpActivityProcessorRxV2 dnpActivityProcessorRx;
    private volatile TLActivityMessageHandlerRxV2<TLObject> disableTranslateActivityMessageHandlerRx;
    private volatile DnpActivityProcessorRxV2 disableTranslateDnpActivityProcessorRx;
    private ClassLoader classLoader;
    private Message message;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private Message multiRegionMessage;
    private MPFIntermediateMessageV2 multiRegionMpfIntermediateMessage;
    private EventHeaders eventHeaders;
    private TLMessagePipeline pipeline;
    private static ModuleContext moduleContext;
    private static ContextLogger logger;
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";
    private static MPFS3Helper mpfS3Helper;
    private static final Long mockTotalMessageSizeForTimer = 1000 * 1000L;
    public static final String KB_TO_MB_SIZE_BUCKET = "100.0 KB - 1.0 MB";
    public static final String SMALL_SIZE_BUCKET = "0.0 KB - 10.0 KB";

    private List<Message> capturedStaticMessages;
    private ArgumentCaptor<Message> s3TransferMessageCaptor;
    private static TestScheduler testScheduler;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DnpActivityProcessorRxV2Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
        testScheduler = new TestScheduler();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DnpActivityProcessorRxV2Test.class);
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
        activityMessageHandlerRx = mock(Activity.class);
        DnpContextRx context = mock(DnpContextRx.class);
        logger = spy(UnitTestUtils.createUnitTestLogger(this.getClass()));
        Mockito.when(context.log()).thenReturn(logger);
        Headers headers = mock(Headers.class);
        eventHeaders = mock(EventHeadersImpl.class);
        MessageHeaders messageHeaders = mock(MessageHeaders.class);
        Mockito.when(context.headers()).thenReturn(headers);
        Mockito.when(context.headers().event()).thenReturn(eventHeaders);
        Mockito.when(context.headers().message()).thenReturn(messageHeaders);
        Mockito.when(context.headers().event().ownerId()).thenReturn(OWNER_ID_2);
        TransportClientRx transportClient = mock(TransportClientRx.class);
        EventClientRx eventClient = mock(EventClientRx.class);
        initGetModelObjectTreeMock("src/test/resources/data/mpf/getModeledObjectTree.json", eventClient);
        Mockito.when(transportClient.events()).thenReturn(eventClient);
        Mockito.when(context.transport()).thenReturn(transportClient);
        capturedStaticMessages = new ArrayList<>();
        s3TransferMessageCaptor = ArgumentCaptor.forClass(Message.class);
        message = MPFBaseUtil.createMockActivityMessage(logger);
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs)
                .withContextLogger(logger);
        multiRegionMessage = MPFBaseUtil.createMockActivityMultiRegionMessage(logger);
        multiRegionMpfIntermediateMessage = new MPFIntermediateMessageV2(multiRegionMessage, contextReqs)
                .withContextLogger(logger);
        Mockito.when(messageHeaders.messageType()).thenReturn(message.getMessageType());
        PowerMockito.spy(MPFErrorHandlingUtil.class);
        mockStatic(MPFErrorHandlingUtil.class, invocationOnMock -> {
            if (invocationOnMock.getMethod().getName().equals("handleMessageError")) {
                Object[] args = invocationOnMock.getArguments();
                return Single.error((Throwable) args[5]);
            }
            return invocationOnMock.callRealMethod();
        });
        Whitebox.setInternalState(MPFErrorHandlingUtil.class, "DEFAULT_NON_RETRYABLE_EXCEPTIONS", "");

        mpfS3Helper = mock(MPFS3Helper.class);
        try {
            whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfS3Helper);
        } catch (Exception e) {
            Assert.fail("MPFS3Helper initialization failed: " + Arrays.toString(e.getStackTrace()));
        }

        Mockito.when(mpfS3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(),
                        any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        Mockito.when(mpfS3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                        anyString(), anyBoolean()))
                .thenAnswer(invocation -> Single.just(io.vertx.core.json.Json.encode(invocation.getArgument(1))));
        Mockito.when(mpfS3Helper.saveMPFMessageToS3(any(Message.class), anyString()))
                .thenAnswer(invocation -> {
                    capturedStaticMessages.add(((Message) invocation.getArgument(0)).clone());
                    return Single.just(invocation.getArgument(1));
                });
        Mockito.when(mpfS3Helper.saveMPFMessageToTransferS3(s3TransferMessageCaptor.capture()))
                .thenAnswer(invocation -> {
                    Message message = invocation.getArgument(0);
                    return Single.fromCallable(() -> MPFS3Helper.generateTransferS3KeyForV2Message(message.getMessageProcessingId(),
                            message.getContext().getHeaders().getContext().getOwnerId(), message.getMessageProcessingStartedTime(),
                            message.getContext().getHeaders().getDataspace()));
                });
        Mockito.when(mpfS3Helper.getAndDecodeS3File(eq(multiRegionMessage.getS3MessageKey()),
                any(ContextLogger.class))).thenReturn(Single.just(multiRegionMessage));
        Vertx vertx = mock(Vertx.class);
        VertxTracer<TraceMessageOperationInformation, TLOperation> mockedTracer = mock(VertxTracer.class);
        VertxInternal vertxInternal = mock(VertxInternal.class);
        when(vertxInternal.tracer()).thenReturn(mockedTracer);
        when(vertx.getDelegate()).thenReturn(vertxInternal);
        JsonObject moduleConfig = mock(JsonObject.class);
        pipeline = mock(TLMessagePipeline.class);
        Mockito.when(pipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMaxMessageProcessingTimeInMins(1));
        TLMessagePipelineManager pipelineManager = mock(TLMessagePipelineManager.class);
        when(pipelineManager.getModuleContext()).thenReturn(moduleContext);
        when(pipelineManager.getContextLogger()).thenReturn(logger);
        when(pipelineManager.getMessagePipelines()).thenReturn(Collections.singletonList(pipeline));
        DnpMessageProcessorV2Builder messageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(activityMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(activityMessageHandlerRx))
                        .withApplicationCoordinator(applicationCoordinator)
                        .withPipelineManager(pipelineManager);
        redisClient = RedisClientHolder.getInstance();
        dnpActivityProcessorRx = new DnpActivityProcessorRxV2(messageProcessorBuilder);
        dnpActivityProcessorRx = spy(dnpActivityProcessorRx);
        disableTranslateActivityMessageHandlerRx = mock(DisableTranslateActivity.class);
        DnpMessageProcessorV2Builder disableMessageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(disableTranslateActivityMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(disableTranslateActivityMessageHandlerRx))
                        .withApplicationCoordinator(applicationCoordinator)
                        .withPipelineManager(pipelineManager);
        disableTranslateDnpActivityProcessorRx = new DnpActivityProcessorRxV2(disableMessageProcessorBuilder);
        disableTranslateDnpActivityProcessorRx = spy(disableTranslateDnpActivityProcessorRx);
        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());

        initTLBuilderMock(context, mpfIntermediateMessage);
        initTranslationMocks(message, context, logger);
    }

    @Test
    public void activityPositiveTest() {
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("1231231");
        messagePayload.setName("LIBSDK");
        message.setTotalMessageSize(mockTotalMessageSizeForTimer);
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2()
                .withMessageType(ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .withResponsePayload(messagePayload)
                .withMessageOptions(new MessageOptions().withMpfS3TagFile(new MPFS3TagFile()
                        .withS3Key("fileS3Key").withS3TypeEnum(S3TypeEnum.DYNAMIC)
                        .withShouldAppendTag(true)));

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .doOnSuccess(value -> {
                    Message resp = (Message) value.get(0);
                    assertNotNull(resp.getMpfS3TagFile());
                    assertEquals("fileS3Key", resp.getMpfS3TagFile().getS3Key());
                    assertEquals(S3TypeEnum.DYNAMIC, resp.getMpfS3TagFile().getS3TypeEnum());
                    assertTrue(resp.getMpfS3TagFile().isShouldAppendTag());
                })
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageProcessingId(),
                        message.getMessageProcessingId()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingStartedTime() ==
                        message.getMessageProcessingStartedTime())
                .assertValue(value -> ((Message) value.get(0)).getStack()
                        .equals(message.getStack()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageType()
                        .equals(message.getMessageType()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageClass()
                        .equals(message.getMessageClass()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestPayload()
                        .equals(message.getPayload()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageService()
                        .equals(message.getMessageService()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestPayloadSchemaName()
                        .equals(message.getPayloadSchemaName()))
                .assertValue(value -> Objects.isNull(((Message) value.get(0)).getS3Details().getRequestDetails()
                                .getRequestPartitionGroupConfiguration()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageContext()
                        .equals(message.getContext()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestTotalMessageSize()
                        == (message.getTotalMessageSize()))
                .assertValue(value -> ((Message) value.get(0)).getMessageState().equals(MPFMessageState.COMPLETED))
                .assertValue(value -> STACK_ENTRY_MP_ID.equals(((Message) value.get(0)).getParentProcessingId()));
        verify(mpfS3Helper, times(0)).getAndDecodeS3File(anyString(), any(ContextLogger.class));
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
        assertEquals(MPFMessageState.COMPLETED, mpfIntermediateMessage.getMessageStateHolder().getMessageState());
        assertMessageHandlerTimerCounter(activityMessageHandlerRx.getClass(), KB_TO_MB_SIZE_BUCKET, false);
    }

    @Test
    public void activityTagFileValidationTest() {
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("1231231");
        messagePayload.setName("LIBSDK");
        message.setTotalMessageSize(mockTotalMessageSizeForTimer);
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2()
                .withMessageType(ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .withResponsePayload(messagePayload)
                .withMessageOptions(new MessageOptions().withMpfS3TagFile(new MPFS3TagFile()
                        .withS3Key(null).withS3TypeEnum(S3TypeEnum.DYNAMIC)
                        .withShouldAppendTag(true)));

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFIllegalArgumentException.class, TAG_FILE_S3_KEY_IS_BLANK);
    }

    @Test
    public void activityPositiveNullStackTest() {
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("1231231");
        messagePayload.setName("LIBSDK");
        message.setTotalMessageSize(mockTotalMessageSizeForTimer);
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2()
                .withMessageType(ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .withResponsePayload(messagePayload);

        mpfIntermediateMessage.getMessage().getContext().getHeaders().setStack(null);
        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> 1 == ((Message) value.get(0)).getContext().getHeaders().getStack().size())
                .assertValue(val -> "local|application-manager|ammodule|app-name:activity:v1|app-name:activity-service:v1"
                        .equals(((Message) val.get(0)).getContext().getHeaders().getStack().get("0")));
    }

    @Test
    public void activityTestNoMessageClass() {
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("1231231");
        messagePayload.setName("LIBSDK");
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2()
                .withMessageType(ACTIVITY_RESPONSE_MESSAGE_TYPE_NO_MESSAGE_CLASS)
                .withResponsePayload(messagePayload);

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage(String.format(MESSAGE_CLASS_MISSING,
                        MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE_NO_MESSAGE_CLASS));
    }

    @Test
    public void activityTimeoutTest() {
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        moduleContext.getConfigMap().put(IS_RETRYABLE_BY_DEFAULT, true);
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("1231231");
        messagePayload.setName("LIBSDK");
        message.setTotalMessageSize(mockTotalMessageSizeForTimer);
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2()
                .withMessageType(ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .withResponsePayload(messagePayload);

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                        .thenAnswer(inv -> Completable.fromAction(() -> testScheduler.advanceTimeBy(2, TimeUnit.MINUTES))
                                .andThen(Single.fromCallable(() -> returnSuccess)));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(TimeoutException.class)
                .assertErrorMessage(String.format(EXPECTED_TIMEOUT_ERROR_MESSAGE,
                        activityMessageHandlerRx.getClass().getSimpleName()));
        verify(activityMessageHandlerRx, times(1)).processMessage(any(), any());
        assertMessageHandlerTimerCounter(activityMessageHandlerRx.getClass(), KB_TO_MB_SIZE_BUCKET, true);
        RxJavaPlugins.setIoSchedulerHandler(null);
    }

    @Test
    public void activityParallelConsumerTimeoutTest() {
        when(pipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMaxMessageProcessingTimeInMins(5)
                .withIsParallelConsumerEnabled(true)
                .withParallelConsumer(new ParallelConsumer()
                        .withMaxMessageProcessingTimeInMins(1)));
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        moduleContext.getConfigMap().put(IS_RETRYABLE_BY_DEFAULT, true);
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("1231231");
        messagePayload.setName("LIBSDK");
        message.setTotalMessageSize(mockTotalMessageSizeForTimer);
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2()
                .withMessageType(ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .withResponsePayload(messagePayload);

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenAnswer(inv -> Completable.fromAction(() -> testScheduler.advanceTimeBy(2, TimeUnit.MINUTES))
                        .andThen(Single.fromCallable(() -> returnSuccess)));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(TimeoutException.class)
                .assertErrorMessage(String.format(EXPECTED_TIMEOUT_ERROR_MESSAGE,
                        activityMessageHandlerRx.getClass().getSimpleName()));
        verify(activityMessageHandlerRx, times(1)).processMessage(any(), any());
        assertMessageHandlerTimerCounter(activityMessageHandlerRx.getClass(), KB_TO_MB_SIZE_BUCKET, true);
        RxJavaPlugins.setIoSchedulerHandler(null);
    }

    @Test
    public void activityWithMessageOptionsPositiveTest() {
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("1231231");
        messagePayload.setName("LIBSDK");
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2()
                .withMessageType(ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .withResponsePayload(messagePayload)
                .withMessageOptions(new MessageOptions()
                        .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                .withPartitionGroupName(PARTITION_GROUP_NAME)
                                .withFailOnInvalidPartitionGroup(true)
                                .withPartitionKey(PARTITION_KEY)));

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        message.setPartitionGroupConfiguration(new PartitionGroupConfiguration()
                .withPartitionGroupName(PARTITION_GROUP_NAME2)
                .withPartitionKey(PARTITION_KEY2)
                .withResponsePartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                .withResponsePartitionKey(PARENT_PARTITION_KEY));
        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageProcessingId(),
                        message.getMessageProcessingId()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingStartedTime() ==
                        message.getMessageProcessingStartedTime())
                .assertValue(value -> ((Message) value.get(0)).getStack()
                        .equals(message.getStack()))
                .assertValue(value -> ((Message) value.get(0)).getPartitionGroupConfiguration().getPartitionGroupName()
                        .equals(PARENT_PARTITION_GROUP_NAME))
                .assertValue(value -> ((Message) value.get(0)).getPartitionGroupConfiguration().getPartitionKey()
                        .equals(PARENT_PARTITION_KEY))
                .assertValue(value -> !((Message) value.get(0)).getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup())
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageType()
                        .equals(message.getMessageType()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageClass()
                        .equals(message.getMessageClass()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestPayload()
                        .equals(message.getPayload()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageService()
                        .equals(message.getMessageService()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestPayloadSchemaName()
                        .equals(message.getPayloadSchemaName()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails()
                        .getRequestPartitionGroupConfiguration().getPartitionGroupName()
                        .equals(PARTITION_GROUP_NAME2))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails()
                        .getRequestPartitionGroupConfiguration().getPartitionKey()
                        .equals(PARTITION_KEY2))
                .assertValue(value -> !((Message) value.get(0)).getS3Details().getRequestDetails()
                        .getRequestPartitionGroupConfiguration().getFailOnInvalidPartitionGroup())
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageContext()
                        .equals(message.getContext()))
                .assertValue(value -> ((Message) value.get(0)).getMessageState().equals(MPFMessageState.COMPLETED));
        verify(mpfS3Helper, times(0)).getAndDecodeS3File(anyString(), any(ContextLogger.class));
        verify(mpfS3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfS3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
    }

    @Test
    public void activityWithResponsePartitionGroup() {
        PartitionGroupConfiguration handlerReturnConfig = new PartitionGroupConfiguration();
        PartitionGroupConfiguration requestConfig = new PartitionGroupConfiguration();
        assertResponsePartitionGroup(handlerReturnConfig, requestConfig);
        assertResponsePartitionGroup(handlerReturnConfig, null);
        assertResponsePartitionGroup(null, requestConfig);

        requestConfig.setResponsePartitionGroupName(PARENT_PARTITION_GROUP_NAME);
        assertResponsePartitionGroup(handlerReturnConfig, requestConfig);
        requestConfig.setResponsePartitionKey(PARENT_PARTITION_KEY);
        assertResponsePartitionGroup(handlerReturnConfig, requestConfig);

        handlerReturnConfig.setPartitionGroupName(PARTITION_GROUP_NAME);
        assertResponsePartitionGroup(handlerReturnConfig, requestConfig);
        handlerReturnConfig.setPartitionKey(PARTITION_KEY);
        assertResponsePartitionGroup(handlerReturnConfig, requestConfig);

        handlerReturnConfig.setPartitionGroupName(null);
        assertResponsePartitionGroup(handlerReturnConfig, requestConfig);
        requestConfig.setResponsePartitionGroupName(null);
        assertResponsePartitionGroup(handlerReturnConfig, requestConfig);
        handlerReturnConfig.setPartitionKey(null);
        assertResponsePartitionGroup(handlerReturnConfig, requestConfig);
        requestConfig.setResponsePartitionKey(null);
        handlerReturnConfig.setPartitionGroupName(PARTITION_GROUP_NAME);
        assertResponsePartitionGroup(handlerReturnConfig, requestConfig);
    }

    /**
     * Asserts the response partition group configuration based on the request partition group configuration.
     *
     * @param handlerReturnConfig The PartitionGroupConfiguration returned by the handler.
     * @param requestConfig       The PartitionGroupConfiguration set on the incoming request message.
     */
    private void assertResponsePartitionGroup(PartitionGroupConfiguration handlerReturnConfig,
                                              PartitionGroupConfiguration requestConfig) {
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("1231231");
        messagePayload.setName("LIBSDK");
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2()
                .withMessageType(ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .withResponsePayload(messagePayload)
                .withMessageOptions(Optional.ofNullable(handlerReturnConfig)
                        .map(config -> new MessageOptions()
                            .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                .withPartitionGroupName(config.getPartitionGroupName())
                                .withPartitionKey(config.getPartitionKey())))
                        .orElse(null));

        doAnswer(inv -> {
            SingleMessage<TLObject> message = inv.getArgument(1);
            Optional.ofNullable(message.getPayloadWrapper().getPartitionGroupConfiguration())
                    .map(pgConfig -> pgConfig
                    .withResponsePartitionGroupName("something")
                    .withResponsePartitionKey("different"));
            return Single.just(returnSuccess);
        }).when(activityMessageHandlerRx).processMessage(any(), any());

        message.setPartitionGroupConfiguration(requestConfig);
        PartitionGroupConfiguration nonNullRequestConfig = Optional.ofNullable(requestConfig)
                .map(config -> new PartitionGroupConfiguration()
                        .withResponsePartitionKey(config.getResponsePartitionKey())
                        .withResponsePartitionGroupName(config.getResponsePartitionGroupName())
                        .withPartitionKey(config.getPartitionKey())
                        .withPartitionGroupName(config.getPartitionGroupName())
                        .withFailOnInvalidPartitionGroup(config.getFailOnInvalidPartitionGroup()))
                .orElse(new PartitionGroupConfiguration());
        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageProcessingId(),
                        message.getMessageProcessingId()))
                .assertValue(value -> StringUtils.equals(((Message) value.get(0)).getPartitionGroupConfiguration()
                                .getPartitionGroupName(), nonNullRequestConfig.getResponsePartitionGroupName()))
                .assertValue(value -> StringUtils.equals(((Message) value.get(0)).getPartitionGroupConfiguration()
                                .getPartitionKey(), nonNullRequestConfig.getResponsePartitionKey()))
                .assertValue(value -> ((Message) value.get(0)).getMessageState().equals(MPFMessageState.COMPLETED));
    }

    @Test
    public void activityPositiveTest_legacyMessage() {
        Message legacyMessage = MPFBaseUtil.createMockLegacyMessage(message);
        MPFIntermediateMessageV2 legacyIntermediateMessage = new MPFIntermediateMessageV2(legacyMessage, contextReqs)
                .withContextLogger(logger);
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE);

        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("1231231");
        messagePayload.setName("LIBSDK");
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(legacyIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageProcessingId(),
                        legacyMessage.getMessageProcessingId()))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getS3MessageKey(),
                        MessageKeyUtils.determineS3MessageKey(legacyMessage)))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getS3MessageFile(),
                        legacyMessage.getMessageProcessingId()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingStartedTime() ==
                        legacyMessage.getMessageProcessingStartedTime())
                .assertValue(value -> ((Message) value.get(0)).getStack()
                        .equals(legacyMessage.getStack()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageContext()
                        .equals(legacyMessage.getContext()))
                .assertValue(value -> ((Message) value.get(0)).getMessageState().equals(MPFMessageState.COMPLETED));
        assertEquals(MPFMessageState.COMPLETED, legacyIntermediateMessage.getMessageStateHolder().getMessageState());
    }

    @Test
    public void activityPositiveTest_forwardingOutboundTest_withEncodedMessage() throws Exception {
        Class clazz = ForwardingOutboundMpfMessageV1.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);
        Message forwardingMessage = MPFBaseUtil.createMockDeciderMessage(logger);
        ForwardingOutboundMpfMessageV1 forwardingMessagePayload = new ForwardingOutboundMpfMessageV1();
        forwardingMessagePayload.setData(
                new Data()
                    .withDestinationTLRegion(OTHER_REGION)
                    .withAppS3Message(Json.encode(forwardingMessage).get())
        );

        Message outboundMessage = MPFBaseUtil.createMockActivityOutboundMessage(
                message, forwardingMessagePayload, logger);
        MPFIntermediateMessageV2 outboundIntermediateMessage =
                new MPFIntermediateMessageV2(outboundMessage, contextReqs)
                        .withContextLogger(logger);

        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();
        returnSuccess.setMessageType(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE);
        returnSuccess.setResponsePayload(forwardingMessagePayload);

        ArgumentCaptor<SingleMessage<TLObject>> argumentCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        Mockito.when(activityMessageHandlerRx.processMessage(any(), argumentCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(outboundIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> value.size() == 0);

        SingleMessage<TLObject> processedMessage = argumentCaptor.getValue();

        verify(mpfS3Helper, never()).generatePresignedUrlTransfer(anyString());
        assertNull(((ForwardingOutboundMpfMessageV1) processedMessage.getPayload())
                .getData().getPresignedS3MessageFile());
        assertEquals(forwardingMessage.getMessageProcessingId(),
                Json.decodeValue(((ForwardingOutboundMpfMessageV1) processedMessage
                        .getPayload()).getData().getAppS3Message(), Message.class).get().getMessageProcessingId());
    }

    @Test
    public void activityPositiveTest_forwardingOutboundTest_withMessageFile() throws Exception {
        Class clazz = ForwardingOutboundMpfMessageV1.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        ForwardingOutboundMpfMessageV1 forwardingMessagePayload = new ForwardingOutboundMpfMessageV1();
        forwardingMessagePayload.setData(
                new Data()
                        .withDestinationTLRegion(OTHER_REGION)
                        .withPresignedS3MessageFile("s3MessageFile")
        );

        Message outboundMessage = MPFBaseUtil.createMockActivityOutboundMessage(
                        message, forwardingMessagePayload, logger);
        MPFIntermediateMessageV2 outboundIntermediateMessage =
                new MPFIntermediateMessageV2(outboundMessage, contextReqs)
                        .withContextLogger(logger);

        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();
        returnSuccess.setMessageType(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE);
        returnSuccess.setResponsePayload(forwardingMessagePayload);

        ArgumentCaptor<SingleMessage<TLObject>> argumentCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        String presignedS3MessageFile = "presignedS3MessageFile";
        Mockito.when(mpfS3Helper.generatePresignedUrlTransfer(any())).thenReturn(Single.just(presignedS3MessageFile));
        Mockito.when(mpfS3Helper.putObjectAsBytes(anyString(), any(), any(S3TypeEnum.class)))
                .thenReturn(Completable.complete());
        String messageAsStringWithAdditionalFields =
                MPFBaseUtil.createMockV2MessageJsonStringWithAdditionalFields(message);
        Mockito.when(mpfS3Helper.getMPFMessageFromS3Transfer(anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(messageAsStringWithAdditionalFields));
        Mockito.when(activityMessageHandlerRx.processMessage(any(), argumentCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(outboundIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> value.size() == 0);

        SingleMessage<TLObject> processedMessage = argumentCaptor.getValue();

        verify(mpfS3Helper, times(1)).generatePresignedUrlTransfer(
                ArgumentMatchers.eq("s3MessageFile"));
        assertEquals(presignedS3MessageFile, ((ForwardingOutboundMpfMessageV1) processedMessage.getPayload())
                .getData().getPresignedS3MessageFile());
    }

    @Test
    public void activityPositiveTest_forwardingOutboundTest_empty() {
        Message outboundMessage = MPFBaseUtil.createMockActivityMessage(mock(ContextLogger.class))
                .withMessageType(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE)
                .withMessageService(FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE);
        MPFIntermediateMessageV2 outboundIntermediateMessage =
                new MPFIntermediateMessageV2(outboundMessage, contextReqs)
                        .withContextLogger(logger);

        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();

        Mockito.when((activityMessageHandlerRx.processMessage(any(), any())))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(outboundIntermediateMessage, mpfS3Helper)
                .doOnSuccess(ign -> assertTrue(Thread.currentThread().getName().startsWith(EXPECTED_IO_THREAD_PREFIX)))
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(List::isEmpty);
    }

    @Test
    public void activityPositiveTest_forwardingOutboundThreadTest() {
        Message outboundMessage = MPFBaseUtil.createMockActivityMessage(mock(ContextLogger.class))
                .withMessageType(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE)
                .withMessageService(FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE);
        MPFIntermediateMessageV2 outboundIntermediateMessage =
                new MPFIntermediateMessageV2(outboundMessage, contextReqs)
                        .withContextLogger(logger);

        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();

        Mockito.when((activityMessageHandlerRx.processMessage(any(), any())))
                .thenReturn(Single.just(returnSuccess)
                        .subscribeOn(Schedulers.single()));

        dnpActivityProcessorRx
                .processMessage(outboundIntermediateMessage, mpfS3Helper)
                .doOnSuccess(ign -> assertTrue(Thread.currentThread().getName().startsWith(EXPECTED_IO_THREAD_PREFIX)))
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(List::isEmpty);
    }

    @Test
    public void activityPositiveTest_multiRegionActivityResponse() {
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE);

        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("1231231");
        messagePayload.setName("LIBSDK");
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(multiRegionMpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE
                        .equals(((Message) value.get(0)).getMessageService()))
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE
                        .equals(((Message) value.get(0)).getMessageType()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getOriginatingTLRegion()))
                .assertValue(value -> DECIDER_MESSAGE_SERVICE.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getMessageService()))
                .assertValue(value -> ACTIVITY_RESPONSE_MESSAGE_TYPE.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getMessageType()))
                .assertValue(value -> multiRegionMessage.getMessageProcessingId().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getMessageProcessingId()))
                .assertValue(value -> multiRegionMessage.getMessageProcessingStartedTime() == MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getMessageProcessingStartedTime())
                .assertValue(value -> 1 == MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getStack().size())
                .assertValue(value -> multiRegionMessage.getMessageType().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getS3Details()
                        .getRequestDetails().getRequestMessageType()))
                .assertValue(value -> multiRegionMessage.getMessageClass().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getS3Details()
                                .getRequestDetails().getRequestMessageClass()))
                .assertValue(value -> multiRegionMessage.getPayload().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getS3Details()
                        .getRequestDetails().getRequestPayload()))
                .assertValue(value -> multiRegionMessage.getMessageService().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getS3Details()
                        .getRequestDetails().getRequestMessageService()))
                .assertValue(value -> multiRegionMessage.getPayloadSchemaName().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getS3Details()
                        .getRequestDetails().getRequestPayloadSchemaName()))
                .assertValue(value -> capturedStaticMessages.get(0).getMessageProcessingId().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getMessageProcessingId()))
                .assertValue(value -> capturedStaticMessages.get(1).getMessageProcessingId().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getMessageProcessingId()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(0)).getPayload()).getData().getDestinationTLRegion()))
                .assertValue(value -> StringUtils.isBlank(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(0)).getPayload()).getData().getPresignedS3MessageFile()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingId().equals(
                        capturedStaticMessages.get(1).getS3Details().getHistory().get(0).getMessageProcessingId()));
        verify(mpfS3Helper, times(2)).saveMPFMessageToS3(any(Message.class), eq(multiRegionMessage.getS3MessageKey()));
        verify(mpfS3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
        Message savedMessageWithHistory = capturedStaticMessages.get(1);
        assertEquals(1, savedMessageWithHistory.getS3Details().getHistory().size());
        assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, savedMessageWithHistory.getS3Details().getHistory().get(0).getMessageType());
        assertEquals(ACTIVITY_RESPONSE_MESSAGE_TYPE, savedMessageWithHistory.getMessageType());
    }

    @Test
    public void activityPositiveTest_largeMultiRegionActivityResponse() {
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE);

        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT));
        messagePayload.setName("LIBSDK");
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(multiRegionMpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE
                        .equals(((Message) value.get(0)).getMessageService()))
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE
                        .equals(((Message) value.get(0)).getMessageType()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(0)).getPayload()).getData().getDestinationTLRegion()))
                .assertValue(value -> StringUtils.isBlank(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(0)).getPayload()).getData().getAppS3Message()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingId().equals(
                        capturedStaticMessages.get(1).getS3Details().getHistory().get(0).getMessageProcessingId()))
                .assertValue(value -> multiRegionMessage.getS3MessageKey().replace("static", "transfer")
                        .equals(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(0)).getPayload()).getData().getPresignedS3MessageFile()));
        verify(mpfS3Helper, times(2)).saveMPFMessageToS3(any(Message.class), eq(multiRegionMessage.getS3MessageKey()));
        verify(mpfS3Helper, times(1)).saveMPFMessageToTransferS3(any(Message.class));
        Message savedMessageWithHistory = capturedStaticMessages.get(1);
        assertEquals(1, savedMessageWithHistory.getS3Details().getHistory().size());
        assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, savedMessageWithHistory.getS3Details().getHistory().get(0).getMessageType());
        assertEquals(ACTIVITY_RESPONSE_MESSAGE_TYPE, savedMessageWithHistory.getMessageType());
        assertEquals(ACTIVITY_RESPONSE_MESSAGE_TYPE, s3TransferMessageCaptor.getValue().getMessageType());
        assertEquals(multiRegionMessage.getS3MessageKey(), s3TransferMessageCaptor.getValue().getS3MessageKey());
    }

    @Test
    public void activityPositiveTest_reprocessedMultiRegionActivity_unavailableRegion() {
        mockUnavailableRegionUtils();
        Message mockPreviousOutboundMessage = MPFBaseUtil.createMockActivityOutboundMessage(
                multiRegionMessage,
                new ForwardingOutboundMpfMessageV1()
                        .withData(new Data()
                                .withDestinationTLRegion(OTHER_REGION)
                                .withPresignedS3MessageFile(multiRegionMessage.getS3MessageKey()
                                        .replace("static", "transfer"))),
                logger);
        Message latestMessage = multiRegionMessage.clone().withS3Details(new MessageS3Detail()
                .withHistory(new ArrayList<>(List.of(MessageHistoryEntry.convertToHistoryEntry(
                        MessageChildListEntry.convertToChildListEntry(mockPreviousOutboundMessage))))));
        Mockito.when(mpfS3Helper.getAndDecodeS3File(eq(multiRegionMessage.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(latestMessage));
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE);

        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("1231231");
        messagePayload.setName("LIBSDK");
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(multiRegionMpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE
                        .equals(((Message) value.get(0)).getMessageService()))
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE
                        .equals(((Message) value.get(0)).getMessageType()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION
                        .equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getOriginatingTLRegion()))
                .assertValue(value -> DECIDER_MESSAGE_SERVICE.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getMessageService()))
                .assertValue(value -> ACTIVITY_RESPONSE_MESSAGE_TYPE.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getMessageType()))
                .assertValue(value -> multiRegionMessage.getMessageProcessingId().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getMessageProcessingId()))
                .assertValue(value -> 1 == MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getStack().size())
                .assertValue(value -> multiRegionMessage.getMessageType().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getS3Details()
                        .getRequestDetails().getRequestMessageType()))
                .assertValue(value -> capturedStaticMessages.get(0).getMessageProcessingId().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getMessageProcessingId()))
                .assertValue(value -> capturedStaticMessages.get(1).getMessageProcessingId().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getMessageProcessingId()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(0)).getPayload()).getData().getDestinationTLRegion()))
                .assertValue(value -> StringUtils.isBlank(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(0)).getPayload()).getData().getPresignedS3MessageFile()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingId().equals(
                        capturedStaticMessages.get(1).getS3Details().getHistory().get(1).getMessageProcessingId()));
        verify(mpfS3Helper, times(2)).saveMPFMessageToS3(any(Message.class), eq(multiRegionMessage.getS3MessageKey()));
        verify(mpfS3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
        verify(mpfS3Helper, times(1)).getAndDecodeS3File(eq(multiRegionMessage.getS3MessageKey()),
                any(ContextLogger.class));
        Message savedMessageForOutbound = capturedStaticMessages.get(0);
        assertEquals(1, savedMessageForOutbound.getS3Details().getHistory().size());
        assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, savedMessageForOutbound.getS3Details().getHistory().get(0).getMessageType());
        assertTrue(StringUtils.isBlank(decodeOutboundPayload(savedMessageForOutbound
                .getS3Details().getHistory().get(0).getPayload()).getData().getAppS3Message()));
        assertEquals(ACTIVITY_RESPONSE_MESSAGE_TYPE, savedMessageForOutbound.getMessageType());
        Message savedMessageWithHistory = capturedStaticMessages.get(1);
        assertEquals(2, savedMessageWithHistory.getS3Details().getHistory().size());
        assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, savedMessageWithHistory.getS3Details().getHistory().get(0).getMessageType());
        assertEquals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, savedMessageWithHistory.getS3Details().getHistory().get(1).getMessageType());
        assertTrue(StringUtils.isBlank(decodeOutboundPayload(savedMessageWithHistory
                .getS3Details().getHistory().get(0).getPayload()).getData().getAppS3Message()));
        assertEquals(ACTIVITY_RESPONSE_MESSAGE_TYPE, savedMessageWithHistory.getMessageType());
    }

    @Test
    public void activityPositiveUpdateContextTest() {
        Mockito.when(eventHeaders.ownerId()).thenReturn(OWNER_ID);
        Mockito.when(eventHeaders.contextualOwner()).thenReturn(OWNER_ID);
        Mockito.when(((CoreHeadersImpl) eventHeaders).getAuthZToken()).thenReturn(AUTHZ_TOKEN);

        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2()
                .withMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .withResponsePayload(new MessagePayload().withId("1231231"));
        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(),
                        "app-name:decider-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageProcessingId(),
                        message.getMessageProcessingId()))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContext()
                        .getAuthzToken().equals(AUTHZ_TOKEN))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContextualOwner()
                        .equals(OWNER_ID))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContext()
                        .getOwnerId().equals(OWNER_ID))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getServiceId()
                        .equals(SERVICE_ID))
                .assertValue(messages -> ((Message) messages.get(0)).getS3MessageKey()
                        .equals(message.getS3MessageKey()))
                .assertValue(messages -> ((Message) messages.get(0)).getS3Details().getRequestDetails()
                        .getRequestMessageContext().getHeaders().getContext().getOwnerId().equals(OWNER_ID_2));
    }

    @Test
    public void activityResponseBusinessObjectOverrideTest() {
        String existingBusinessObject = "{\"key\":\"existingValue\"}";
        String responseBusinessObject = "{\"key\":\"modifiedValue\"}";
        message.getContext().getHeaders().setBusinessObject(existingBusinessObject);

        MessagePayload messagePayload = new MessagePayload().withId("1231231");
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2()
                .withMessageType(ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .withResponsePayload(messagePayload)
                .withMessageOptions(new MessageOptions()
                        .withHeadersOverride(new EventClientRx.HeadersOverride()
                                .withBusinessObject(responseBusinessObject)));
        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(messages -> responseBusinessObject.equals(
                        ((Message) messages.get(0)).getContext().getHeaders().getBusinessObject()));
    }

    @Test
    public void activityPositiveUpdatePayloadTest() {
        try {
            Class clazz = PresignedUrlTestClass.class;
            PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);
        } catch (Exception exception) {
            fail("Failed to mock pre-signed url test class loader");
        }
        PresignedUrlTestClass presignedUrlPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        String mpfS3Payload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location")).get();

        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2()
                .withMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .withResponsePayload(presignedUrlPayload);

        PowerMockito.when(mpfS3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                anyString(), anyBoolean()))
                .thenReturn(Single.just(io.vertx.core.json.Json.encode(presignedUrlPayload)));
        ArgumentCaptor<SingleMessage<TLObject>> singleMessageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        Mockito.when(activityMessageHandlerRx.processMessage(any(), singleMessageCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));

        when(mpfS3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(mpfS3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        verify(mpfS3Helper, times(1)).generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                anyString(), anyBoolean());
        assertEquals(singleMessageCaptor.getValue().getPayload(), presignedUrlPayload);
    }

    @Test
    public void activityEmptyStackTest() {
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE);

        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("1231231");
        messagePayload.setName("LIBSDK");
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        Message incomingMessage = message.clone().withStack(List.of());
        var msg = new MPFIntermediateMessageV2(incomingMessage, contextReqs)
        .withContextLogger(logger);
        dnpActivityProcessorRx
                .processMessage(msg, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> value.size() == 0);
    }

    @Test
    public void activityEmptyStackPresignedUrlTest() {
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE);

        returnSuccess.setResponsePayload(MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl"));

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        Message incomingMessage = message.clone().withStack(List.of());
        var msg = new MPFIntermediateMessageV2(incomingMessage, contextReqs)
                .withContextLogger(logger);
        dnpActivityProcessorRx
                .processMessage(msg, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> value.size() == 0);
        verify(mpfS3Helper, never()).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

    @Test
    public void activityTranslatePositiveTest() {
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getPayload(), "hello apt"));
    }

    @Test
    public void disableTranslateFlagTest() {
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        message.setTotalMessageSize(1024L * 1024L * 1025L);
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(disableTranslateActivityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        disableTranslateDnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getPayload(), k1));
        assertMessageHandlerTimerCounter(disableTranslateActivityMessageHandlerRx.getClass(), "> 1.0 GB", false);
    }

    @Test
    public void emptyMessageFailureTest() {
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();
        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx.processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFIllegalArgumentException.class);
    }

    @Test
    public void activityPresignedUrlFailureTest() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("invalidPresignedUrl");

        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2()
                .withMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .withResponsePayload(originalPayload);
        when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        when(mpfS3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.error(new MPFBadRequestException("Failed to copy presigned url field")));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage("Failed to copy presigned url field");

        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        verify(activityMessageHandlerRx, times(1)).processMessage(any(), any());
        verifyStatic(MPFErrorHandlingUtil.class, times(1));
        MPFErrorHandlingUtil.handleMessageError(same(mpfIntermediateMessage), same(message.getStack()), anyMap(),
                any(ModuleContext.class), anyBoolean(), any(MPFBadRequestException.class), any(MPFS3Helper.class));
    }

    @Test
    public void activityRetryablePresignedUrlFailureTest() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");

        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2()
                .withMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .withResponsePayload(originalPayload);
        when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        when(mpfS3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.error(new RetryableException("Failed to copy presigned url field")));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(RetryableException.class)
                .assertErrorMessage("Failed to copy presigned url field");

        verify(mpfS3Helper, times(4)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        verify(activityMessageHandlerRx, times(4)).processMessage(any(), any());
        verifyStatic(MPFErrorHandlingUtil.class, times(1));
        MPFErrorHandlingUtil.handleMessageError(same(mpfIntermediateMessage), same(message.getStack()), anyMap(),
                any(ModuleContext.class), anyBoolean(), any(RetryableException.class), any(MPFS3Helper.class));
    }

    @Test
    public void transientExceptionFailureTestOld() {
        when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException("Expected")));
        message.setTotalMessageSize(mockTotalMessageSizeForTimer);
        dnpActivityProcessorRx.processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFRetryableException.class);
        verify(activityMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                .processMessage(any(), any());
        assertMessageHandlerTimerCounter(activityMessageHandlerRx.getClass(), KB_TO_MB_SIZE_BUCKET, true, 4);
    }

    @Test
    public void transientExceptionFailureTest() {
        when(activityMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new RetryableException("Expected")));
        String expectedEntry = "local|application-manager|ammodule|app-name:activity:v1|app-name:activity-service:v1";
        dnpActivityProcessorRx.processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(RetryableException.class);
        verify(activityMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                .processMessage(any(), any());
        assertEquals(MAX_STACK_ENTRIES, mpfIntermediateMessage.getMessage().getContext().getHeaders().getStack().size());
        assertEquals(expectedEntry, mpfIntermediateMessage.getMessage().getContext().getHeaders().getStack().get("9"));
        assertEquals(1, mpfIntermediateMessage.getMessage().getContext().getHeaders().getStack().values().stream()
                .filter(expectedEntry::equals).count());
    }

    @Test
    public void transientExceptionFailurePresignedUrlTest() {
        try {
            Class clazz = PresignedUrlTestClass.class;
            PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);
        } catch (Exception exception) {
            fail("Failed to mock pre-signed url test class loader");
        }
        String mpfS3Payload = com.tracelink.dnp.utils.parser.Json
                .encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location")).get();
        when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new RetryableException("Expected")));
        List<PresignedUrlTestClass> mockPresignedUrlPayloads =
                MPFBaseUtil.createMockTlObjectsWithPresignedUrls(EnvironmentUtils.getMessageRetries() + 1);
        when(mpfS3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                        anyString(), anyBoolean()))
                .thenReturn(Single.just(io.vertx.core.json.Json.encode(mockPresignedUrlPayloads.get(0))))
                .thenReturn(Single.just(io.vertx.core.json.Json.encode(mockPresignedUrlPayloads.get(1))))
                .thenReturn(Single.just(io.vertx.core.json.Json.encode(mockPresignedUrlPayloads.get(2))))
                .thenReturn(Single.just(io.vertx.core.json.Json.encode(mockPresignedUrlPayloads.get(3))));
        ArgumentCaptor<SingleMessage<TLObject>> singleMessageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        mpfIntermediateMessage.getMessage().setPayload(mpfS3Payload);
        when(activityMessageHandlerRx.processMessage(any(), singleMessageCaptor.capture()))
                    .thenReturn(Single.error(new RetryableException("Expected")));
        dnpActivityProcessorRx.processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(RetryableException.class);
        verify(activityMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                .processMessage(any(), any());
        verify(mpfS3Helper, times(EnvironmentUtils.getMessageRetries() + 1))
                .generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(), anyString(),
                        anyBoolean());
        assertEquals(singleMessageCaptor.getAllValues().stream().map(SingleMessage::getPayload)
                .collect(Collectors.toList()), mockPresignedUrlPayloads);
        ArgumentCaptor<MPFIntermediateMessageV2> failedMessageCaptor =
                ArgumentCaptor.forClass(MPFIntermediateMessageV2.class);
        verifyStatic(MPFErrorHandlingUtil.class, times(1));
        MPFErrorHandlingUtil.handleMessageError(failedMessageCaptor.capture(), eq(message.getStack()), anyMap(),
                any(ModuleContext.class), anyBoolean(), any(RetryableException.class), any(MPFS3Helper.class));
        assertEquals(failedMessageCaptor.getValue().getMessage().getPayload(), mpfS3Payload);
    }

    @Test
    public void permanentExceptionFailureTest() {
        when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFBadRequestException("PERMANENT_ERROR_MESSAGE", new HashMap<>())));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage("PERMANENT_ERROR_MESSAGE");

        verify(activityMessageHandlerRx, times(1))
                .processMessage(any(), any());
    }

    @Test
    public void handlerThrowExceptionFailureTest() {
        when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        dnpActivityProcessorRx.processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(IllegalStateException.class)
                .assertErrorMessage("Illegal State");

        verify(activityMessageHandlerRx, times(4))
                .processMessage(any(), any());
    }

    @Test
    public void handlerErrorNoStack() {
        Mockito.reset(activityMessageHandlerRx);
        when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        mpfIntermediateMessage.getMessage().setStack(Collections.emptyList());

        dnpActivityProcessorRx.processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(IllegalStateException.class)
                .assertErrorMessage("Illegal State");

        verify(activityMessageHandlerRx, times(4))
                .processMessage(any(DnpContextRx.class), any(SingleMessage.class));
    }

    @Test
    public void retryableByDefaultTestEmConfig() {
        Whitebox.setInternalState(MPFErrorHandlingUtil.class, "DEFAULT_NON_RETRYABLE_EXCEPTIONS",
                "java.lang.IllegalStateException");
        when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new IllegalStateException("Expected")));

        var configMap = moduleContext.getConfigMap();
        configMap.put(IS_RETRYABLE_BY_DEFAULT, true);
        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(IllegalStateException.class)
                .assertErrorMessage("Expected");

        verify(activityMessageHandlerRx, times(1))
                .processMessage(any(), any());
    }

    @Test
    public void retryableByDefaultTestMPFNonRetryableException() {
        when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new NonRetryableException("Expected")));

        var configMap = moduleContext.getConfigMap();
        configMap.put(IS_RETRYABLE_BY_DEFAULT, true);
        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(NonRetryableException.class)
                .assertErrorMessage("Expected");

        verify(activityMessageHandlerRx, times(1))
                .processMessage(any(), any());
    }

    @Test
    public void retryableByDefaultTestAppConfig() {
        when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new IllegalStateException("Expected")));

        var configMap = moduleContext.getConfigMap();
        configMap.put(IS_RETRYABLE_BY_DEFAULT, true);
        configMap.put(MPF_NON_RETRYABLE_EXCEPTIONS, "java.lang.IllegalStateException");
        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(IllegalStateException.class)
                .assertErrorMessage("Expected");

        verify(activityMessageHandlerRx, times(1))
                .processMessage(any(), any());
    }

    @Test
    public void retryableByDefaultTestRetries() {
        Whitebox.setInternalState(MPFErrorHandlingUtil.class, "DEFAULT_NON_RETRYABLE_EXCEPTIONS",
                "java.lang.IllegalStateException");

        var configMap = moduleContext.getConfigMap();
        configMap.put(IS_RETRYABLE_BY_DEFAULT, true);
        configMap.put(MPF_NON_RETRYABLE_EXCEPTIONS, "");

        when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new IllegalStateException("Expected")));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertError(IllegalStateException.class)
                .assertErrorMessage("Expected");

        verify(activityMessageHandlerRx, times(4))
                .processMessage(any(), any());
    }

    @Test
    public void testMessageSizeRangeAppConfig() {
        var configMap = moduleContext.getConfigMap();
        configMap.put(MESSAGE_SIZE_RANGE_CONFIG_KEY, "");

        message.setStack(List.of());
        when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(new TLActivityReturnV2()));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertValue(val -> val.size() == 0);
        assertMessageHandlerTimerCounter(activityMessageHandlerRx.getClass(), "0.0 KB - 10.0 KB", false);

        configMap.put(MESSAGE_SIZE_RANGE_CONFIG_KEY, "2048,1,1024,3,15,70]");
        message.setTotalMessageSize(71L * 1024L);
        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertValue(val -> val.size() == 0);
        assertMessageHandlerTimerCounter(activityMessageHandlerRx.getClass(), "15.0 KB - 1.024 MB", false);

        configMap.put(MESSAGE_SIZE_RANGE_CONFIG_KEY, "2048,1,1024,3,15,70");
        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage, mpfS3Helper)
                .test()
                .awaitCount(1)
                .assertValue(val -> val.size() == 0);
        assertMessageHandlerTimerCounter(activityMessageHandlerRx.getClass(), "70.0 KB - 1.024 MB", false);
    }

    /**
     * Increment a counter (by 1) tracking how many times a timer should have been invoked and assert on it.
     *
     * @param handlerClass      Message handler class
     * @param bucket            Message size bucket of timer that should be incremented
     * @param isFailure         Whether should increment failure (true) or success (false) processMessage timer
     */
    private static void assertMessageHandlerTimerCounter(Class<?> handlerClass, String bucket, boolean isFailure) {
        assertMessageHandlerTimerCounter(handlerClass, bucket, isFailure, 1);
    }

    /**
     * Increment a counter (by 1) tracking how many times a timer should have been invoked and assert on it.
     *
     * @param handlerClass      Message handler class
     * @param bucket            Message size bucket of timer that should be incremented
     * @param isFailure         Whether should increment failure (true) or success (false) processMessage timer
     * @param expectedCount Number of times we're expecting the timer to be invoked.
     */
    private static void assertMessageHandlerTimerCounter(Class<?> handlerClass, String bucket, boolean isFailure,
                                                         int expectedCount) {
        assertMessageHandlerTimerCounter(handlerClass, bucket, isFailure, expectedCount, moduleContext);
    }

    /**
     * Increment a counter tracking how many times a timer should have been invoked and assert on it.
     *
     * @param handlerClass  Message handler class
     * @param bucket        Message size bucket of timer that should be incremented
     * @param isFailure     Whether should increment failure (true) or success (false) processMessage timer
     * @param expectedCount Number of times we're expecting the timer to be invoked.
     * @param moduleContext Message handler's module context
     */
    static void assertMessageHandlerTimerCounter(Class<?> handlerClass, String bucket, boolean isFailure,
                                                         int expectedCount, ModuleContext moduleContext) {
        String handlerName = handlerClass.getCanonicalName();
        assertEquals(expectedCount, DefaultMetricRegistry.instance(moduleContext)
                .timer(handlerName, isFailure ? MetricUtils.HANDLE_MESSAGE_ERROR_TIMER : MetricUtils.HANDLE_MESSAGE_SUCCESS_TIMER,
                        Pair.of(MetricUtils.MESSAGE_SIZE_TAG, bucket)).count(), 0.0);
    }

    @TLMessageHandler(
            messageType = "app-name:activity:v1",
            messageService = "app-name:activity-service:v1"
    )
    public static class Activity implements TLActivityMessageHandlerRxV2<TLObject> {

        @Override
        public Single<TLActivityReturnV2> processMessage(DnpContextRx dnpContextRx, SingleMessage<TLObject> payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app-name:activity:v1",
            messageService = "app-name:activity-service:v1",
            disableTranslation = true
    )
    public static class DisableTranslateActivity implements TLActivityMessageHandlerRxV2<TLObject> {

        @Override
        public Single<TLActivityReturnV2> processMessage(DnpContextRx dnpContextRx, SingleMessage<TLObject> payload) {
            return null;
        }
    }
}
