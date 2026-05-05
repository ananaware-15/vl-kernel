/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.TimerJsonData;
import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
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
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.messages.TLMessageFlowState;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ApplicationManagerFetchAppMessageInfoResponseV6;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv5.MessageServiceManagerTimerMessagePayloadV5;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.sdk.exceptions.MPFIllegalArgumentException;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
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
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.reactivex.schedulers.TestScheduler;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.json.Json;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.Strings;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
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
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2.DUPLICATE_TAG_FILE_S3_KEYS;
import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2.TAG_FILE_S3_KEY_IS_BLANK;
import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2.TAG_FILE_S3_TYPE_ENUM_IS_NULL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.AUTHZ_TOKEN_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONTEXTUAL_OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_TL_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE_ONE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE_BYPASS_S3;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.EXPECTED_IO_THREAD_PREFIX;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE_BYPASS_S3;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_PROCESSING_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_RESPONSE_PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARENT_RESPONSE_PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_KEY2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.STACK_ENTRY_MP_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.VERSION_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockGetObjectResponse;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockNotificationMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeSubmitTimerPayloadV5;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.updateIntermediateMessageHeadersForDecoupled;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.IS_RETRYABLE_BY_DEFAULT;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.MPF_NON_RETRYABLE_EXCEPTIONS;
import static com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE;
import static com.tracelink.dnp.sdk.utils.CallStackUtils.MAX_STACK_ENTRIES;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.EXPECTED_TIMEOUT_ERROR_MESSAGE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_CLASS_MISSING;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TRANSACTION_WORKFLOW_PAUSE_TYPE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for decider message processors
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest({
        JsonSchemaManager.class, MPFErrorHandlingUtil.class, EnvironmentUtils.class, Utils.class
})
public class DnpDeciderProcessorRxV2Test extends MPFTestBaseHelper {
    private volatile TLDeciderMessageHandlerRxV2<SingleMessage<TLObject>> deciderMessageHandlerRx;
    private volatile DnpDeciderProcessorRxV2 dnpDeciderProcessorRx;
    private volatile TLDeciderMessageHandlerRxV2<SingleMessage<TLObject>> disableTranslateDeciderMessageHandlerRx;
    private volatile DnpDeciderProcessorRxV2 disableTranslateDnpDeciderProcessorRx;
    private ClassLoader classLoader;
    private ContextLogger logger;
    private Message message;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private Message responseMessage;
    private MPFIntermediateMessageV2 responseMpfIntermediateMessage;
    private Message parentDeciderMessage;
    private TLMessagePipeline pipeline;
    private EventHeaders eventHeaders;
    private DnpContextRx context = mock(DnpContextRx.class);
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";
    private static MPFS3Helper mpfs3Helper;
    private static TestScheduler testScheduler;
    private final ArgumentCaptor<SingleMessage> singleMsgCaptor = ArgumentCaptor.forClass(SingleMessage.class);

    private List<MessageStackEntry> capturedStack = null;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DnpDeciderProcessorRxV2Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
        testScheduler = new TestScheduler();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DnpDeciderProcessorRxV2Test.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV6.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();
        init();
    }

    public void init() {
        super.init();
        deciderMessageHandlerRx = PowerMockito.mock(Decider.class);
        context = mock(DnpContextRx.class);
        logger = mock(ContextLogger.class);
        when(context.log()).thenReturn(logger);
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
        message = MPFBaseUtil.createMockDeciderMessage(logger);
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);
        mpfIntermediateMessage.setContextLogger(logger);
        mockStatic(Utils.class);
        when(Utils.createLogger(any(HeadersInternalRequestHeaderV2.class), anyString(), any(ModuleContext.class)))
                .thenReturn(logger);
        when(messageHeaders.messageType()).thenReturn(message.getMessageType());
        PowerMockito.spy(MPFErrorHandlingUtil.class);
        mockStatic(MPFErrorHandlingUtil.class, invocationOnMock -> {
            if (invocationOnMock.getMethod().getName().equals("handleMessageError")) {
                Object[] args = invocationOnMock.getArguments();
                capturedStack = invocationOnMock.getArgument(1);
                return Single.error((Throwable) args[5]);
            }
            return invocationOnMock.callRealMethod();
        });

        responseMessage = MPFBaseUtil.createMockDeciderResponseMessage(logger);
        responseMpfIntermediateMessage = new MPFIntermediateMessageV2(responseMessage, contextReqs);
        responseMpfIntermediateMessage.setContextLogger(logger);
        parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(context.log(), responseMessage, false);

        mpfs3Helper = mock(MPFS3Helper.class);
        try {
            whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3Helper);
        } catch (Exception e) {
            fail("MPFS3Helper initialization failed: " + Arrays.toString(e.getStackTrace()));
        }

        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(),
                any(ContextLogger.class))).thenReturn(Single.just(parentDeciderMessage));
        when(mpfs3Helper.getAndDecodeS3File(eq(message.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(message));
        when(mpfs3Helper.getAndDecodeS3File(eq(message.getS3MessageKey()), anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(message));
        when(mpfs3Helper.getAndDecodeS3File(eq(responseMessage.getS3MessageKey()), anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(responseMessage));
        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage));
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class)))
                .thenReturn(Single.defer(() -> Single.fromCallable(() -> parentDeciderMessage)));
        when(mpfs3Helper.saveMPFMessageToS3(any(Message.class), anyString()))
                .thenAnswer(invocation -> Single.just(invocation.getArgument(1)));
        when(mpfs3Helper.saveMPFMessageToS3(any(Message.class), eq(parentDeciderMessage.getS3MessageKey())))
                .thenAnswer(invocation -> {
                    parentDeciderMessage = invocation.getArgument(0);
                    return Single.fromCallable(() -> invocation.getArgument(1));
                });

        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(), any(Message.class),
                any(ContextLogger.class))).thenReturn(Completable.complete());
        when(mpfs3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                        anyString(), anyBoolean()))
                .thenAnswer(invocation -> Single.just(Json.encode(invocation.getArgument(1))));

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
                        .withMessageHandler(deciderMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(deciderMessageHandlerRx))
                        .withApplicationCoordinator(applicationCoordinator)
                        .withPipelineManager(pipelineManager);
        dnpDeciderProcessorRx = new DnpDeciderProcessorRxV2(messageProcessorBuilder);
        dnpDeciderProcessorRx = PowerMockito.spy(dnpDeciderProcessorRx);
        disableTranslateDeciderMessageHandlerRx = mock(DisableTranslateDecider.class);
        DnpMessageProcessorV2Builder disableTranslateProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(disableTranslateDeciderMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(disableTranslateDeciderMessageHandlerRx))
                        .withApplicationCoordinator(applicationCoordinator)
                        .withPipelineManager(pipelineManager);
        disableTranslateDnpDeciderProcessorRx = new DnpDeciderProcessorRxV2(disableTranslateProcessorBuilder);
        disableTranslateDnpDeciderProcessorRx = PowerMockito.spy(disableTranslateDnpDeciderProcessorRx);
        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        mockStatic(JsonSchemaManager.class);
        when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());
        initTLBuilderMock(context, mpfIntermediateMessage);
        initTranslationMocks(message, context, logger);
    }

    @Test
    public void deciderPositiveTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), singleMsgCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));

        AtomicReference<Long> childProcessingStartedTime = new AtomicReference<>();

        TestObserver<List<MPFPayloadBase>> outgoingMessages = dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> {
                    childProcessingStartedTime.set(((Message) value.get(0)).getMessageProcessingStartedTime());
                    return true;
                });

        DnpActivityProcessorRxV2Test.assertMessageHandlerTimerCounter(deciderMessageHandlerRx.getClass(),
                DnpActivityProcessorRxV2Test.SMALL_SIZE_BUCKET, false, 1, moduleContext);
        assertEquals(STACK_ENTRY_MP_ID, singleMsgCaptor.getValue().getParentProcessingId());
        assertEquals(ACTIVITY_MESSAGE_SERVICE, ((Message) outgoingMessages.values().get(0).get(0)).getMessageService());
        assertEquals("app-name:decider-service-one:v1", ((Message) outgoingMessages.values().get(0).get(0)).getStack().get(0).getMessageService());
        assertEquals("app-name:decider-service:v1", ((Message) outgoingMessages.values().get(0).get(0)).getStack().get(1).getMessageService());
        assertEquals(((Message) outgoingMessages.values().get(0).get(0)).getParentProcessingId(), mpfIntermediateMessage.getMessage().getMessageProcessingId());
        assertEquals(2, ((Message) outgoingMessages.values().get(0).get(0)).getStack().size());
        assertEquals(MPFMessageState.AWAITING_RESPONSE, mpfIntermediateMessage.getMessageStateHolder().getMessageState());
        assertEquals(childProcessingStartedTime.get(),
                Long.valueOf(mpfIntermediateMessage.getMessageStateHolder().getChildProcessingStartedTime()));
        assertEquals(ACTIVITY_MESSAGE_SERVICE, mpfIntermediateMessage.getMessageStateHolder().getTargetMessageService());
        assertEquals(((Message) outgoingMessages.values().get(0).get(0)).getMessageService(), mpfIntermediateMessage.getMessageStateHolder().getTargetMessageService());
    }

    @Test
    public void deciderPositiveTagFilesTest() {
        String requestTagFile = "outgoingRequestTagFile";
        String factTagFile = "outgoingFactTagFile";
        String timerTagFile = "outgoingTimerTagFile";
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        requestMessage.setMessageOptions(new MessageOptions()
                .withMpfS3TagFile(new MPFS3TagFile().withS3Key(requestTagFile)
                        .withS3TypeEnum(S3TypeEnum.DYNAMIC)));
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        returnSuccess.withFact(new TLFactMessageV2()
                .withMessageType(FACT_MESSAGE_TYPE)
                .withPayload(new MessagePayload())
                .withMessageOptions(new MessageOptions()
                    .withMpfS3TagFile(new MPFS3TagFile().withS3TypeEnum(S3TypeEnum.STATIC)
                            .withS3Key(factTagFile))));

        returnSuccess.withTimer(new TLTimerMessageV2()
                .withTimerName("test-timer")
                .withPayload(new MessagePayload())
                .withMessageType(FACT_MESSAGE_TYPE)
                .withMsUntilExecute(100000)
                .withMessageOptions(new MessageOptions().withMpfS3TagFile(new MPFS3TagFile()
                        .withS3TypeEnum(S3TypeEnum.ARCHIVE)
                        .withS3Key(timerTagFile)
                        .withShouldAppendTag(true))));

        when(deciderMessageHandlerRx.processMessage(any(), any(SingleMessage.class)))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .doOnSuccess(messages -> {
                    assertEquals(3, messages.size());
                    Message fact = (Message) messages.get(0);
                    assertEquals(factTagFile, fact.getMpfS3TagFile().getS3Key());
                    assertEquals(S3TypeEnum.STATIC, fact.getMpfS3TagFile().getS3TypeEnum());
                    assertFalse(fact.getMpfS3TagFile().isShouldAppendTag());

                    Message request = (Message) messages.get(1);
                    assertEquals(requestTagFile, request.getMpfS3TagFile().getS3Key());
                    assertEquals(S3TypeEnum.DYNAMIC, request.getMpfS3TagFile().getS3TypeEnum());
                    assertFalse(request.getMpfS3TagFile().isShouldAppendTag());

                    Message timer = (Message) messages.get(2);
                    assertEquals(timerTagFile, timer.getMpfS3TagFile().getS3Key());
                    assertEquals(S3TypeEnum.ARCHIVE, timer.getMpfS3TagFile().getS3TypeEnum());
                    assertTrue(timer.getMpfS3TagFile().isShouldAppendTag());
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void deciderNegativeTagFilesNoS3Key() {
        String requestTagFile = "outgoingRequestTagFile";
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        requestMessage.setMessageOptions(new MessageOptions()
                .withMpfS3TagFile(new MPFS3TagFile().withS3Key(requestTagFile)
                        .withS3TypeEnum(S3TypeEnum.DYNAMIC)));
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        returnSuccess.withFact(new TLFactMessageV2()
                .withMessageType(FACT_MESSAGE_TYPE)
                .withPayload(new MessagePayload())
                .withMessageOptions(new MessageOptions()
                        .withMpfS3TagFile(new MPFS3TagFile().withS3TypeEnum(S3TypeEnum.STATIC))));

        when(deciderMessageHandlerRx.processMessage(any(), any(SingleMessage.class)))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFIllegalArgumentException.class, TAG_FILE_S3_KEY_IS_BLANK);
    }

    @Test
    public void deciderNegativeTagFilesNoS3KTypeEnum() {
        String requestTagFile = "outgoingRequestTagFile";
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        requestMessage.setMessageOptions(new MessageOptions()
                .withMpfS3TagFile(new MPFS3TagFile().withS3Key(requestTagFile)));
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), any(SingleMessage.class)))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFIllegalArgumentException.class, TAG_FILE_S3_TYPE_ENUM_IS_NULL);
    }

    @Test
    public void deciderNegativeDuplicateTagFiles() {
        String tagFile = "tagFile";
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        requestMessage.setMessageOptions(new MessageOptions()
                .withMpfS3TagFile(new MPFS3TagFile().withS3Key(tagFile)
                        .withS3TypeEnum(S3TypeEnum.DYNAMIC)));
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        returnSuccess.withFact(new TLFactMessageV2()
                .withMessageType(FACT_MESSAGE_TYPE)
                .withPayload(new MessagePayload())
                .withMessageOptions(new MessageOptions()
                        .withMpfS3TagFile(new MPFS3TagFile().withS3TypeEnum(S3TypeEnum.DYNAMIC)
                                .withS3Key(tagFile))));

        when(deciderMessageHandlerRx.processMessage(any(), any(SingleMessage.class)))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFIllegalArgumentException.class, DUPLICATE_TAG_FILE_S3_KEYS + tagFile);
    }

    @Test
    public void deciderPositiveDuplicateTagFilesDifferentTypes() {
        String tagFile = "tagFile";
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        requestMessage.setMessageOptions(new MessageOptions()
                .withMpfS3TagFile(new MPFS3TagFile().withS3Key(tagFile)
                        .withS3TypeEnum(S3TypeEnum.DYNAMIC)));
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        returnSuccess.withFact(new TLFactMessageV2()
                .withMessageType(FACT_MESSAGE_TYPE)
                .withPayload(new MessagePayload())
                .withMessageOptions(new MessageOptions()
                        .withMpfS3TagFile(new MPFS3TagFile().withS3TypeEnum(S3TypeEnum.STATIC)
                                .withS3Key(tagFile))));

        when(deciderMessageHandlerRx.processMessage(any(), any(SingleMessage.class)))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.size() == 2);
    }

    @Test
    public void deciderPositiveNullStackTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), singleMsgCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));

        mpfIntermediateMessage.getMessage().getContext().getHeaders().setStack(null);

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> 1 == ((Message) value.get(0)).getContext().getHeaders().getStack().size())
                .assertValue(val -> "local|application-manager|ammodule|app-name:decider:v1|app-name:decider-service:v1"
                        .equals(((Message) val.get(0)).getContext().getHeaders().getStack().get("0")));
    }

    @Test
    public void deciderThreadTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess)
                        .subscribeOn(Schedulers.computation()));

        mpfIntermediateMessage.getMessage().getContext().getHeaders().setStack(null);

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .doOnSuccess(ign -> assertTrue(Thread.currentThread().getName().startsWith(EXPECTED_IO_THREAD_PREFIX)))
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> 1 == ((Message) value.get(0)).getContext().getHeaders().getStack().size())
                .assertValue(val -> "local|application-manager|ammodule|app-name:decider:v1|app-name:decider-service:v1"
                        .equals(((Message) val.get(0)).getContext().getHeaders().getStack().get("0")));
    }

    @Test
    public void requestSendRequestNoIncomingPgConfig() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(new MessageOptions()
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME)
                                        .withPartitionKey(PARTITION_KEY))))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);

        when(deciderMessageHandlerRx.processMessage(any(), singleMsgCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));

        message.setPartitionGroupConfiguration(null);

        AtomicReference<Long> childProcessingStartedTime = new AtomicReference<>();

        TestObserver<List<MPFPayloadBase>> outgoingMessages = dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> {
                    childProcessingStartedTime.set(((Message) value.get(0)).getMessageProcessingStartedTime());
                    return true;
                });

        assertEquals("app-name:activity-service:v1", ((Message) outgoingMessages.values().get(0).get(0)).getMessageService());
        assertEquals("app-name:decider-service-one:v1", ((Message) outgoingMessages.values().get(0).get(0)).getStack().get(0).getMessageService());
        assertEquals("app-name:decider-service:v1", ((Message) outgoingMessages.values().get(0).get(0)).getStack().get(1).getMessageService());
        assertEquals(((Message) outgoingMessages.values().get(0).get(0)).getParentProcessingId(), mpfIntermediateMessage.getMessage().getMessageProcessingId());
        assertEquals(2, ((Message) outgoingMessages.values().get(0).get(0)).getStack().size());
        assertNull(((Message) outgoingMessages.values().get(0).get(0)).getPartitionGroupConfiguration().getResponsePartitionGroupName());
        assertNull(((Message) outgoingMessages.values().get(0).get(0)).getPartitionGroupConfiguration().getResponsePartitionKey());
        assertEquals(PARTITION_GROUP_NAME, ((Message) outgoingMessages.values().get(0).get(0)).getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals(PARTITION_KEY, ((Message) outgoingMessages.values().get(0).get(0)).getPartitionGroupConfiguration().getPartitionKey());
        assertEquals(2, ((Message) outgoingMessages.values().get(0).get(0)).getStack().size());
        assertEquals(MPFMessageState.AWAITING_RESPONSE, mpfIntermediateMessage.getMessageStateHolder().getMessageState());
        assertEquals(childProcessingStartedTime.get(),
                Long.valueOf(mpfIntermediateMessage.getMessageStateHolder().getChildProcessingStartedTime()));
        assertEquals(ACTIVITY_MESSAGE_SERVICE, mpfIntermediateMessage.getMessageStateHolder().getTargetMessageService());
        assertEquals(((Message) outgoingMessages.values().get(0).get(0)).getMessageService(), mpfIntermediateMessage.getMessageStateHolder().getTargetMessageService());
        DnpActivityProcessorRxV2Test.assertMessageHandlerTimerCounter(deciderMessageHandlerRx.getClass(),
                DnpActivityProcessorRxV2Test.SMALL_SIZE_BUCKET, false, 1, moduleContext);
        assertEquals(STACK_ENTRY_MP_ID, singleMsgCaptor.getValue().getParentProcessingId());

        assertNull(singleMsgCaptor.getValue().getPayloadWrapper().getPartitionGroupConfiguration());
    }

    @Test
    public void deciderNegativeTestNoMessageClass() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE_NO_MESSAGE_CLASS);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage(String.format(MESSAGE_CLASS_MISSING,
                        MPFBaseUtil.ACTIVITY_MESSAGE_TYPE_NO_MESSAGE_CLASS));
    }

    @Test
    public void deciderNegativeTestInvalidMessageClass() {
        TLDeciderReturnV2 deciderReturn = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageService(DECIDER_MESSAGE_SERVICE)
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withPayload(new MessagePayload()))
                .withRequest(new TLRequestMessageV2()
                        .withMessageService(DECIDER_MESSAGE_SERVICE)
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withPayload(new MessagePayload())
                        .withSendNoResponse(true))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(deciderReturn));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage(String.format("Invalid messageType %s for sending request.",
                        DECIDER_RESPONSE_MESSAGE_TYPE));
    }

    @Test
    public void deciderNegativeTestNoCoupledRequest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withSendNoResponse(true));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage("requestList on decider response cannot be empty");

        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage("requestList on decider response cannot be empty");
    }

    @Test
    public void deciderNegativeTestIgnoreDuplicateCoupledRequest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE)
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withSendNoResponse(false));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(RetryableException.class)
                .assertErrorMessage(String.format("Decider returned %s action type "
                        + "but specified a coupled request/response message in the %s list",
                        TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE, "request"));
    }

    @Test
    public void deciderNegativeTestIgnoreDuplicateCoupledTimerRequest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE)
                .withTimer(new TLTimerMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withSendNoResponse(false)
                        .withTimerName("coupledTimerRequest")
                        .withMsUntilExecute(5000));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(RetryableException.class)
                .assertErrorMessage(String.format("Decider returned %s action type "
                                + "but specified a coupled request/response message in the %s list",
                        TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE, "timer"));
    }

    @Test
    public void deciderNegativeTestTooManyCoupledRequests() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withSendNoResponse(true))
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withSendNoResponse(false))
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withSendNoResponse(false));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage("Scatter/Gather not implemented yet, number "
                        + "of requests between request and timer list on decider response cannot be more than one.");
    }

    @Test
    public void deciderTimeoutTest() {
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        moduleContext.getConfigMap().put(IS_RETRYABLE_BY_DEFAULT, true);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                        .thenAnswer(inv -> Completable.fromAction(() -> testScheduler.advanceTimeBy(2, TimeUnit.MINUTES))
                                .andThen(Single.fromCallable(() -> returnSuccess)));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(TimeoutException.class)
                .assertErrorMessage(String.format(EXPECTED_TIMEOUT_ERROR_MESSAGE,
                        deciderMessageHandlerRx.getClass().getSimpleName()));
        verify(deciderMessageHandlerRx, times(1)).processMessage(any(), any());
        RxJavaPlugins.setIoSchedulerHandler(null);
    }

    @Test
    public void deciderParallelConsumerTimeoutTest() {
        when(pipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMaxMessageProcessingTimeInMins(5)
                .withIsParallelConsumerEnabled(true)
                .withParallelConsumer(new ParallelConsumer()
                        .withMaxMessageProcessingTimeInMins(1)));
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        moduleContext.getConfigMap().put(IS_RETRYABLE_BY_DEFAULT, true);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenAnswer(inv -> Completable.fromAction(() -> testScheduler.advanceTimeBy(2, TimeUnit.MINUTES))
                        .andThen(Single.fromCallable(() -> returnSuccess)));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(TimeoutException.class)
                .assertErrorMessage(String.format(EXPECTED_TIMEOUT_ERROR_MESSAGE,
                        deciderMessageHandlerRx.getClass().getSimpleName()));
        verify(deciderMessageHandlerRx, times(1)).processMessage(any(), any());
        RxJavaPlugins.setIoSchedulerHandler(null);
    }

    @Test
    public void deciderPositiveRoutingFallbackTest() {
        Message messageWithUpdatedOwner = message.clone();
        messageWithUpdatedOwner.getContext().withPublishingOwnerId(OWNER_ID_2);
        MPFIntermediateMessageV2 intermediateMessageV2 = new MPFIntermediateMessageV2(messageWithUpdatedOwner,
                contextReqs)
                .withContextLogger(logger);

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(intermediateMessageV2, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().get(1).getOwnerId().equals(OWNER_ID_2))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2);
    }

    @Test
    public void deciderPositivePresignedUrlTest() {
        try {
            Class clazz = PresignedUrlTestClass.class;
            PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);
        } catch (Exception exception) {
            fail("Failed to mock pre-signed url test class loader");
        }
        PresignedUrlTestClass presignedUrlPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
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
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withTimerName("testPresignedUrlTimer2")
                        .withMsUntilExecute(1000)
                        .withPayload(presignedUrlPayload));

        PowerMockito.when(mpfs3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                anyString(), anyBoolean())).thenReturn(Single.just(Json.encode(presignedUrlPayload)));
        ArgumentCaptor<SingleMessage<TLObject>> singleMessageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        when(deciderMessageHandlerRx.processMessage(any(), singleMessageCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));

        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());

        List<Message> outgoingMessages = dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .values().get(0).stream().map(msg -> (Message) msg).collect(Collectors.toList());

        assertEquals(message.getMessageProcessingId(), outgoingMessages.get(0).getParentProcessingId());
        assertEquals(message.getMessageProcessingId(), outgoingMessages.get(1).getParentProcessingId());
        assertEquals(message.getMessageProcessingId(), outgoingMessages.get(2).getParentProcessingId());
        assertEquals(message.getMessageProcessingId(), outgoingMessages.get(3).getParentProcessingId());
        verify(mpfs3Helper, times(4)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                anyString(), anyBoolean());
        assertEquals(singleMessageCaptor.getValue().getPayload(), presignedUrlPayload);
    }

    @Test
    public void deciderResponseTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService(DECIDER_MESSAGE_SERVICE_ONE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 1)
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingId().equals(getS3IdForMessage()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingStartedTime()
                        == getProcessingStartedTimeForMessage())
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
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestTotalMessageSize()
                        == message.getTotalMessageSize())
                .assertValue(value -> STACK_ENTRY_MP_ID.equals(((Message) value.get(0)).getParentProcessingId()));

        assertEquals(MPFMessageState.COMPLETED, mpfIntermediateMessage.getMessageStateHolder().getMessageState());
    }

    @Test
    public void deciderResponseTestNoMessageClass() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE_NO_MESSAGE_CLASS);
        requestMessage.setMessageService(DECIDER_MESSAGE_SERVICE_ONE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage(String.format(MESSAGE_CLASS_MISSING,
                        MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE_NO_MESSAGE_CLASS));
    }

    @Test
    public void deciderResponseTest_legacyMessage() {
        Message legacyMessage = MPFBaseUtil.createMockLegacyMessage(message);
        legacyMessage.setS3MessageKey(MessageKeyUtils.determineS3MessageKey(legacyMessage));
        MPFIntermediateMessageV2 legacyIntermediateMessage = new MPFIntermediateMessageV2(legacyMessage, contextReqs)
                .withContextLogger(logger);
        when(mpfs3Helper.getAndDecodeS3File(eq(MessageKeyUtils.determineS3MessageKey(legacyMessage)),
                any(ContextLogger.class))).thenReturn(Single.just(legacyMessage));

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService(DECIDER_MESSAGE_SERVICE_ONE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(legacyIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 1)
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingId()
                        .equals(legacyMessage.getMessageProcessingId()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingStartedTime()
                        == legacyMessage.getMessageProcessingStartedTime())
                .assertValue(value -> ((Message) value.get(0)).getS3MessageKey().equals(MessageKeyUtils.determineS3MessageKey(legacyMessage)))
                .assertValue(value -> ((Message) value.get(0)).getS3MessageFile().equals(legacyMessage.getMessageProcessingId()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageContext()
                        .equals(legacyMessage.getContext()));
    }

    @Test
    public void deciderResponseUpdateContextTest() {
        when(eventHeaders.ownerId()).thenReturn(OWNER_ID_2);
        when(eventHeaders.contextualOwner()).thenReturn(OWNER_ID_2);
        when(((CoreHeadersImpl) eventHeaders).getAuthZToken()).thenReturn(AUTHZ_TOKEN_2);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withPayload(new MessagePayload())
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContext()
                        .getAuthzToken().equals(AUTHZ_TOKEN_2))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContextualOwner()
                        .equals(OWNER_ID_2))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContext()
                        .getOwnerId().equals(OWNER_ID_2))
                .assertValue(messages -> ((Message) messages.get(0)).getS3MessageKey()
                        .equals(mpfIntermediateMessage.getMessage().getS3MessageKey()))
                .assertValue(messages -> ((Message) messages.get(0)).getS3Details().getRequestDetails()
                        .getRequestMessageContext().getHeaders().getContext().getOwnerId().equals(OWNER_ID));
    }

    @Test
    public void deciderResponseDifferentMsgSrvTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService("unknown");
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 1)
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingId().equals(getS3IdForMessage()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingStartedTime()
                        == getProcessingStartedTimeForMessage());
    }

    @Test
    public void deciderResponseDifferentDestinationRegionTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(new AdminMessageOptions().withDestinationRegion("unknown")))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getMessageService(), DECIDER_MESSAGE_SERVICE_ONE))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 1)
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingId().equals(getS3IdForMessage()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingStartedTime()
                        == getProcessingStartedTimeForMessage())
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()));
    }

    @Test
    public void timerMessageCreateSuccessTest1() {

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();

        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService(DECIDER_MESSAGE_SERVICE_ONE);
        MessagePayload ml = new MessagePayload();
        requestMessage.setPayload(ml);

        TLTimerMessageV2 timerMessage = new TLTimerMessageV2();
        timerMessage.setTimerName("TimerCreateTest");
        timerMessage.setMsUntilExecute(2000);
        timerMessage.setMessageType(FACT_MESSAGE_TYPE);
        timerMessage.setPayload(new MessagePayload());
        List<TLTimerMessageV2> timerList = new ArrayList<>();
        timerList.add(timerMessage);

        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setRequestList(List.of(requestMessage));
        returnSuccess.setTimerList(timerList);

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> (value.size() == 2))
                .assertValue(value -> ((Message) value.get(1)).getMessageType()
                        .equals(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(value -> mpfIntermediateMessage.getMessage().getMessageProcessingId()
                        .equals(((Message) value.get(1)).getParentProcessingId()));
    }

    @Test
    public void requestTimerMessageCreateSuccessTest() {

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();

        TLTimerMessageV2 timerMessage = new TLTimerMessageV2()
                .withTimerName("TimerCreateTest")
                .withMsUntilExecute(2000)
                .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withPayload(new MessagePayload());

        returnSuccess.withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                .withTimer(timerMessage);

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> (value.size() == 1))
                .assertValue(value -> ((Message) value.get(0)).getMessageType()
                        .equals(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(value -> mpfIntermediateMessage.getMessage().getMessageProcessingId()
                        .equals(((Message) value.get(0)).getParentProcessingId()));
    }

    @Test
    public void timerMessageWithDestinationRegionCreateTest() {

        TLTimerMessageV2 timerMessage = new TLTimerMessageV2();
        timerMessage.setTimerName("TimerCreateTest");
        timerMessage.setMsUntilExecute(2000);
        timerMessage.setMessageService(DECIDER_MESSAGE_SERVICE_ONE);
        timerMessage.setMessageType(DECIDER_MESSAGE_TYPE);
        timerMessage.setPayload(new MessagePayload());
        timerMessage.setMessageOptions(new AdminMessageOptions().withDestinationRegion(OTHER_REGION));
        List<TLTimerMessageV2> timerList = new ArrayList<>();
        timerList.add(timerMessage);


        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setTimerList(timerList);

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> (value.size() == 1))
                .assertValue(value -> ((Message) value.get(0)).getMessageType()
                        .equals(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> {
                    TimerJsonData jsonData = Json.decodeValue(MPFBaseUtil.decodeSubmitTimerPayloadV5(((Message) value.get(0))
                            .getPayload()).getData().getJsonBlob(), TimerJsonData.class);
                    return OTHER_REGION.equals(jsonData.getDestinationRegion());
                });
    }

    @Test
    public void timerMessageWithMessageFlowCreateTest() {

        TLTimerMessageV2 timerMessage = new TLTimerMessageV2();
        timerMessage.setTimerName("TimerCreateTest");
        timerMessage.setMsUntilExecute(2000);
        timerMessage.setMessageService(DECIDER_MESSAGE_SERVICE_ONE);
        timerMessage.setMessageType(DECIDER_MESSAGE_TYPE);
        timerMessage.setPayload(new MessagePayload());
        List<TLTimerMessageV2> timerList = new ArrayList<>();
        timerList.add(timerMessage);


        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setTimerList(timerList);

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        mpfIntermediateMessage.getMessage().setMessageFlow(new TLMessageFlowState().withCurrentBaseState("baseState"));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> (value.size() == 1))
                .assertValue(value -> ((Message) value.get(0)).getMessageType()
                        .equals(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()));
    }

    @Test
    public void timerMessageDecoupledCreateSuccessTest() {

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();

        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService(DECIDER_MESSAGE_SERVICE_ONE);
        MessagePayload ml = new MessagePayload();
        requestMessage.setPayload(ml);

        TLTimerMessageV2 timerMessage = new TLTimerMessageV2();
        timerMessage.setTimerName("TimerCreateTest");
        timerMessage.setMsUntilExecute(2000);
        timerMessage.setMessageService(DECIDER_MESSAGE_SERVICE);
        timerMessage.setMessageType(DECIDER_MESSAGE_TYPE);
        timerMessage.setPayload(new MessagePayload());
        timerMessage.setSendNoResponse(true);
        List<TLTimerMessageV2> timerList = new ArrayList<>();
        timerList.add(timerMessage);

        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setRequestList(List.of(requestMessage));
        returnSuccess.setTimerList(timerList);
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenAnswer(invocation -> {
                    updateIntermediateMessageHeadersForDecoupled(mpfIntermediateMessage);
                    return Single.just(returnSuccess);
                });

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> (value.size() == 2))
                .assertValue(value -> STACK_ENTRY_MP_ID.equals(((Message) value.get(0)).getParentProcessingId()))
                .assertValue(value -> ((Message) value.get(1)).getMessageType()
                        .equals(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(value -> ((Message) value.get(1)).getStack().isEmpty())
                .assertValue(value -> ((Message) value.get(1)).getPayload().contains("qwerty-qwertz-azerty"))
                .assertValue(value -> !((Message) value.get(1)).getPayload().contains("headerStackEntry7"))
                .assertValue(value -> ((Message) value.get(1)).getPayload().contains("headerStackEntry10"))
                .assertValue(value -> mpfIntermediateMessage.getMessage().getMessageProcessingId()
                        .equals(((Message) value.get(1)).getParentProcessingId()))
                .assertValue(value -> ((Message) value.get(1)).getPayload()
                        .contains(mpfIntermediateMessage.getMessage().getMessageProcessingId()));
    }

    @Test
    public void responseTimerMessageCreateFailureTest() {

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();

        TLTimerMessageV2 timerMessage = new TLTimerMessageV2()
                .withTimerName("responseTimerMessageCreateFailureTest")
                .withMsUntilExecute(2000)
                .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                .withPayload(new MessagePayload());

        returnSuccess.withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE)
                .withTimer(timerMessage);

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(err -> err instanceof MPFBadRequestException);
    }

    @Test
    public void timerAndRequestTimerMessageCreateFailureTest() {

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();

        TLRequestMessageV2 requestMessage = new TLRequestMessageV2()
                .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withPayload(new MessagePayload());

        TLTimerMessageV2 timerMessage = new TLTimerMessageV2()
                .withTimerName("TimerCreateTest")
                .withMsUntilExecute(2000)
                .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                .withPayload(new MessagePayload())
                .withMessageType(DECIDER_MESSAGE_TYPE);
        List<TLTimerMessageV2> timerList = new ArrayList<>();
        timerList.add(timerMessage);

        returnSuccess.withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                .withRequest(requestMessage)
                .withTimerList(timerList);

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(err -> err instanceof MPFBadRequestException);
    }

    @Test
    public void deciderRequestSendResponseTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(new MessageOptions()
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME2)
                                        .withPartitionKey(PARTITION_KEY2))))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);

        when(deciderMessageHandlerRx.processMessage(any(DnpContextRx.class), any()))
                .thenAnswer(inv -> {
                    SingleMessage<TLObject> message = inv.getArgument(1);
                    message.getPayloadWrapper().getPartitionGroupConfiguration()
                            .withResponsePartitionGroupName("something")
                            .withResponsePartitionKey("different");
                    return Single.just(returnSuccess);
                });

        mpfIntermediateMessage.getMessage().getStack().clear();
        mpfIntermediateMessage.getMessage().getStack().add(new MessageStackEntry()
                .withMessageProcessingId(STACK_ENTRY_MP_ID)
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withMessageService(DECIDER_MESSAGE_SERVICE)
                .withS3VersionId("parentVersionId"));
        message.setPartitionGroupConfiguration(new PartitionGroupConfiguration()
                .withPartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                .withResponsePartitionKey(PARENT_PARTITION_KEY));
        message.setParentProcessingId(STACK_ENTRY_MP_ID);
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getMessageService(), DECIDER_MESSAGE_SERVICE))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 1)
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingId().equals(getS3IdForMessage()))
                .assertValue(value -> ((Message) value.get(0)).getParentProcessingId().equals(((Message) value.get(0)).getStack().get(0).getMessageProcessingId()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingStartedTime() == getProcessingStartedTimeForMessage())
                .assertValue(value -> null == ((Message) value.get(0)).getPartitionGroupConfiguration().getPartitionGroupName())
                .assertValue(value -> null == ((Message) value.get(0)).getPartitionGroupConfiguration().getResponsePartitionGroupName())
                .assertValue(value -> null == ((Message) value.get(0)).getPartitionGroupConfiguration().getResponsePartitionKey())
                .assertValue(value -> ((Message) value.get(0)).getPartitionGroupConfiguration().getPartitionKey().equals(PARENT_PARTITION_KEY));
    }

    @Test
    public void deciderRequestSendResponseAndFactBypassS3Test() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE_BYPASS_S3)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload()))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE_BYPASS_S3)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);

        when(deciderMessageHandlerRx.processMessage(any(DnpContextRx.class), any()))
                .thenReturn(Single.just(returnSuccess));

        mpfIntermediateMessage.getMessage().getStack().clear();
        mpfIntermediateMessage.getMessage().getStack().add(new MessageStackEntry()
                .withMessageProcessingId(STACK_ENTRY_MP_ID)
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withMessageService(DECIDER_MESSAGE_SERVICE)
                .withS3VersionId("parentVersionId"));
        message.setParentProcessingId(STACK_ENTRY_MP_ID);
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> ((Message) value.get(0)).isBypassS3())
                .assertValue(value -> ((Message) value.get(0)).getMessageType().equals(FACT_MESSAGE_TYPE_BYPASS_S3))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(1)).getMessageService(), DECIDER_MESSAGE_SERVICE))
                .assertValue(value -> ((Message) value.get(1)).getStack().size() == 1)
                .assertValue(value -> ((Message) value.get(1)).getMessageProcessingId().equals(getS3IdForMessage()))
                .assertValue(value -> ((Message) value.get(1)).getParentProcessingId().equals(((Message) value.get(1)).getStack().get(0).getMessageProcessingId()))
                .assertValue(value -> ((Message) value.get(1)).getMessageProcessingStartedTime() == getProcessingStartedTimeForMessage())
                .assertValue(value -> !((Message) value.get(1)).isBypassS3());
    }

    @Test
    public void deciderRequestSendResponseMPFS3TagFileTest() {
        String responseMessageTagFile = "responseMessageTagFile";
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(new MessageOptions()
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME2)
                                        .withPartitionKey(PARTITION_KEY2))
                                .withMpfS3TagFile(new MPFS3TagFile().withS3Key("responseMessageTagFile")
                                        .withS3TypeEnum(S3TypeEnum.STATIC))))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);

        when(deciderMessageHandlerRx.processMessage(any(DnpContextRx.class), any()))
                .thenAnswer(inv -> {
                    SingleMessage<TLObject> message = inv.getArgument(1);
                    message.getPayloadWrapper().getPartitionGroupConfiguration()
                            .withResponsePartitionGroupName("something")
                            .withResponsePartitionKey("different");
                    return Single.just(returnSuccess);
                });

        mpfIntermediateMessage.getMessage().getStack().clear();
        mpfIntermediateMessage.getMessage().getStack().add(new MessageStackEntry()
                .withMessageProcessingId(STACK_ENTRY_MP_ID)
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withMessageService(DECIDER_MESSAGE_SERVICE)
                .withS3VersionId("parentVersionId"));
        message.setPartitionGroupConfiguration(new PartitionGroupConfiguration()
                .withPartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                .withResponsePartitionKey(PARENT_PARTITION_KEY));
        message.setParentProcessingId(STACK_ENTRY_MP_ID);
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .doOnSuccess(messages -> {
                    assertEquals(1, messages.size());
                    Message responseMessage = (Message) messages.get(0);
                    assertEquals(responseMessageTagFile, responseMessage.getMpfS3TagFile().getS3Key());
                    assertEquals(S3TypeEnum.STATIC, responseMessage.getMpfS3TagFile().getS3TypeEnum());
                    assertFalse(responseMessage.getMpfS3TagFile().isShouldAppendTag());
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void deciderRequestSendResponseMPFS3TagFileNoS3TypeTest() {
        String responseMessageTagFile = "responseMessageTagFile";
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(new MessageOptions()
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME2)
                                        .withPartitionKey(PARTITION_KEY2))
                                .withMpfS3TagFile(new MPFS3TagFile().withS3Key("responseMessageTagFile"))))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);

        when(deciderMessageHandlerRx.processMessage(any(DnpContextRx.class), any()))
                .thenAnswer(inv -> {
                    SingleMessage<TLObject> message = inv.getArgument(1);
                    message.getPayloadWrapper().getPartitionGroupConfiguration()
                            .withResponsePartitionGroupName("something")
                            .withResponsePartitionKey("different");
                    return Single.just(returnSuccess);
                });

        mpfIntermediateMessage.getMessage().getStack().clear();
        mpfIntermediateMessage.getMessage().getStack().add(new MessageStackEntry()
                .withMessageProcessingId(STACK_ENTRY_MP_ID)
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withMessageService(DECIDER_MESSAGE_SERVICE)
                .withS3VersionId("parentVersionId"));
        message.setPartitionGroupConfiguration(new PartitionGroupConfiguration()
                .withPartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                .withResponsePartitionKey(PARENT_PARTITION_KEY));
        message.setParentProcessingId(STACK_ENTRY_MP_ID);
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFIllegalArgumentException.class, TAG_FILE_S3_TYPE_ENUM_IS_NULL);
    }

    @Test
    public void deciderRequestSendResponseBusinessObjectOverrideTest() {
        String existingBusinessObject = "{\"existing\":\"businessObject\"}";
        String responseBusinessObject = "{\"response\":\"businessObject\"}";
        message.getContext().getHeaders().setBusinessObject(existingBusinessObject);

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(new MessageOptions()
                                .withHeadersOverride(new EventClientRx.HeadersOverride()
                                        .withBusinessObject(responseBusinessObject))))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);

        when(deciderMessageHandlerRx.processMessage(any(DnpContextRx.class), any()))
                .thenAnswer(inv -> {
                    SingleMessage<TLObject> singleMessage = inv.getArgument(1);
                    singleMessage.getPayloadWrapper().getPartitionGroupConfiguration()
                            .withResponsePartitionGroupName("something")
                            .withResponsePartitionKey("different");
                    return Single.just(returnSuccess);
                });

        mpfIntermediateMessage.getMessage().getStack().clear();
        mpfIntermediateMessage.getMessage().getStack().add(new MessageStackEntry()
                .withMessageProcessingId(STACK_ENTRY_MP_ID)
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withMessageService(DECIDER_MESSAGE_SERVICE)
                .withS3VersionId("parentVersionId"));
        message.setPartitionGroupConfiguration(new PartitionGroupConfiguration()
                .withPartitionGroupName(PARENT_PARTITION_GROUP_NAME)
                .withResponsePartitionKey(PARENT_PARTITION_KEY));
        message.setParentProcessingId(STACK_ENTRY_MP_ID);

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(messages -> responseBusinessObject.equals(
                        ((Message) messages.get(0)).getContext().getHeaders().getBusinessObject()));
    }

    @Test
    public void deciderActivityRequest_OutOfBoundTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        mpfIntermediateMessage.getMessage().getStack().clear();
        mpfIntermediateMessage.getMessage().getStack().add(new MessageStackEntry()
                .withMessageProcessingId("id")
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withMessageService(DECIDER_MESSAGE_SERVICE));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2);
    }

    @Test
    public void deciderResponseSendResponseReprocessedMessageTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE)
                .withRequest(new TLRequestMessageV2()
                        .withPayload(new MessagePayload())
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE));
        MessageStackEntry parentMessageStackEntry = responseMessage.getStack().get(responseMessage.getStack().size() - 2);
        MessageStackEntry requestMessageStackEntry = MessageUtils.getLatestMessageStackEntry(responseMessage);
        String expectedRequestVersionId = "requestVersionId";
        Optional.ofNullable(requestMessageStackEntry)
                .ifPresent(stackEntry -> stackEntry.setS3VersionId(expectedRequestVersionId));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        // Test that a response message will use s3Details from the latest message, but request details from versioned message
        // except for requestTotalMessageSize which should be adjusted to the message file size of the latest message
        parentDeciderMessage.setMessageType(DECIDER_RESPONSE_MESSAGE_TYPE);
        long mockUrlSize = 10000;
        long allowedSizeDelta = 50;
        Message originalRequestMessage = parentDeciderMessage.clone()
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                        .withResponsePartitionKey(PARTITION_KEY2)
                        .withResponsePartitionGroupName(PARTITION_GROUP_NAME2))
                .withS3VersionId(expectedRequestVersionId);
        MessageS3Detail originalRequestS3Details = originalRequestMessage.getS3Details();
        // Get totalMessageSize for message before any s3 details would have been added.
        originalRequestMessage.setS3Details(null);
        originalRequestMessage.setTotalMessageSize(mockUrlSize + Json.encode(originalRequestMessage).length());
        originalRequestMessage.setS3Details(originalRequestS3Details);
        when(mpfs3Helper.getAndDecodeS3File(eq(requestMessageStackEntry), eq(false), any(ContextLogger.class)))
                .thenReturn(Single.just(originalRequestMessage));

        Message updatedLatestRequestMessage = parentDeciderMessage.clone().withS3VersionId(VERSION_ID);
        updatedLatestRequestMessage.getS3Details().getHistory().add(MessageHistoryEntry.convertToHistoryEntry(
                MessageChildListEntry.convertToChildListEntry(createMockNotificationMessage(logger))));

        // Exclude requestDetails from expected requestTotalMessageSize
        long expectedRequestTotalMessageSize = Json.encode(updatedLatestRequestMessage).length() + mockUrlSize;
        // Mock requestDetails having been set in preprocessing.
        updatedLatestRequestMessage.getS3Details().setRequestDetails(originalRequestMessage.createMessageRequestDetailForSelf());
        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedLatestRequestMessage));

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getMessageService(), parentMessageStackEntry.getMessageService()))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), parentMessageStackEntry.getMessageService()))
                .assertValue(value -> parentMessageStackEntry.getMessageProcessingId().equals(((Message) value.get(0)).getParentProcessingId()))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 1)
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageType()
                        .equals(DECIDER_MESSAGE_TYPE))
                .assertValue(value -> Math.abs(((Message) value.get(0)).getS3Details().getRequestDetails().getRequestTotalMessageSize()
                         - expectedRequestTotalMessageSize) <= allowedSizeDelta)
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getHistory().size()
                        == updatedLatestRequestMessage.getS3Details().getHistory().size())
                .assertValue(value -> ((Message) value.get(0)).getPartitionGroupConfiguration().getPartitionGroupName()
                        .equals(PARTITION_GROUP_NAME2))
                .assertValue(value -> ((Message) value.get(0)).getPartitionGroupConfiguration().getPartitionKey()
                        .equals(PARTITION_KEY2));
        verify(mpfs3Helper, times(1)).getAndDecodeS3File(eq(requestMessageStackEntry),
                eq(false), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).getAndDecodeS3File(eq(requestMessageStackEntry),
                eq(true), any(ContextLogger.class));
    }

    @Test
    public void deciderResponseSendResponseReprocessedMessageTest_failVersionedRead() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE)
                .withRequest(new TLRequestMessageV2()
                        .withPayload(new MessagePayload())
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE));
        MessageStackEntry requestMessageStackEntry = MessageUtils.getLatestMessageStackEntry(responseMessage);
        String expectedRequestVersionId = "requestVersionId";
        requestMessageStackEntry.setS3VersionId(expectedRequestVersionId);

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        // Test that if a versioned read fails, then the message will not be processed because context variable
        // lookup will have failed
        parentDeciderMessage.setMessageType(DECIDER_RESPONSE_MESSAGE_TYPE);

        when(mpfs3Helper.getAndDecodeS3File(eq(requestMessageStackEntry), eq(false), any(ContextLogger.class)))
                .thenReturn(Single.error(new RuntimeException("Failed to read versioned request message")));

        Message updatedLatestRequestMessage = parentDeciderMessage.clone().withS3VersionId(VERSION_ID);
        when(mpfs3Helper.getAndDecodeS3File(eq(requestMessageStackEntry), eq(true), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedLatestRequestMessage));

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(RuntimeException.class);
        verify(deciderMessageHandlerRx, never()).processMessage(any(), any());
        verify(mpfs3Helper, times(4)).getAndDecodeS3File(eq(requestMessageStackEntry),
                eq(false), any(ContextLogger.class));
        verify(mpfs3Helper, times(4)).getAndDecodeS3File(eq(requestMessageStackEntry),
                eq(true), any(ContextLogger.class));
    }

    @Test
    public void deciderResponseSendRequestTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), singleMsgCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));

        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage
                        .withParentProcessingId(PARENT_PROCESSING_ID)
                        .withPartitionGroupConfiguration(new PartitionGroupConfiguration())));

        AtomicReference<Long> childProcessingStartedTime = new AtomicReference<>();

        TestObserver<List<MPFPayloadBase>> outgoingMessages = dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> {
                    childProcessingStartedTime.set(((Message) value.get(0)).getMessageProcessingStartedTime());
                    return true;
                });

        assertEquals(ACTIVITY_MESSAGE_SERVICE, ((Message) outgoingMessages.values().get(0).get(0)).getMessageService());
        assertEquals("app-name:decider-service-one:v1", ((Message) outgoingMessages.values().get(0).get(0)).getStack().get(0).getMessageService());
        assertEquals("app-name:decider-service:v1", ((Message) outgoingMessages.values().get(0).get(0)).getStack().get(1).getMessageService());
        assertEquals(2, ((Message) outgoingMessages.values().get(0).get(0)).getStack().size());
        assertEquals(DECIDER_RESPONSE_MESSAGE_TYPE, ((Message) outgoingMessages.values().get(0).get(0)).getStack().get(1).getMessageType());
        assertEquals(MPFMessageState.AWAITING_RESPONSE, responseMpfIntermediateMessage.getMessageStateHolder().getMessageState());
        assertEquals(ACTIVITY_MESSAGE_SERVICE, responseMpfIntermediateMessage.getMessageStateHolder().getTargetMessageService());
        assertEquals(childProcessingStartedTime.get(),
                Long.valueOf(responseMpfIntermediateMessage.getMessageStateHolder().getChildProcessingStartedTime()));
        assertEquals(((Message) outgoingMessages.values().get(0).get(0)).getMessageService(), responseMpfIntermediateMessage.getMessageStateHolder().getTargetMessageService());
        assertNull(((Message) outgoingMessages.values().get(0).get(0)).getPartitionGroupConfiguration().getResponsePartitionGroupName());
        assertNull(((Message) outgoingMessages.values().get(0).get(0)).getPartitionGroupConfiguration().getResponsePartitionKey());

        assertEquals(parentDeciderMessage.getMessageProcessingId(), singleMsgCaptor.getValue().getParentProcessingId());
    }

    @Test
    public void deciderResponseSendRequestReprocessedMessageTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        Map<String, String> testContextVars = new HashMap<>();
        testContextVars.put("deciderResponseSendRequestReprocessedMessageTest-CVKey",
                "deciderResponseSendRequestReprocessedMessageTest-CVVal");
        String expectedRequestVersionId = "deciderResponseSendRequestReprocessedMessageTest-requestVersionId";
        MessageUtils.getLatestMessageStackEntry(responseMessage).setS3VersionId(expectedRequestVersionId);
        ArgumentCaptor<SingleMessage<TLObject>> singleMessageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getMessageProcessingId()), eq(expectedRequestVersionId), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage.withContextVariables(testContextVars)
                        .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                .withPartitionGroupName(PARTITION_GROUP_NAME2)
                                .withPartitionKey(PARTITION_KEY2))));

        when(deciderMessageHandlerRx.processMessage(any(), singleMessageCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(1).getMessageType(), DECIDER_RESPONSE_MESSAGE_TYPE))
                .assertValue(value -> Strings.CS.equals(PARTITION_GROUP_NAME2,
                        ((Message) value.get(0)).getPartitionGroupConfiguration().getResponsePartitionGroupName()))
                .assertValue(value -> Strings.CS.equals(PARTITION_KEY2,
                        ((Message) value.get(0)).getPartitionGroupConfiguration().getResponsePartitionKey()));
        assertEquals(testContextVars, singleMessageCaptor.getValue().getContextVariables());
    }

    @Test
    public void deciderResponseSendRequestTest_legacyMessage() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        Message legacyResponseMessage = MPFBaseUtil.createMockLegacyMessage(responseMessage);
        MPFIntermediateMessageV2 legacyResponseIntermediateMessage = new MPFIntermediateMessageV2(legacyResponseMessage,
                contextReqs)
                .withContextLogger(logger);

        Message parentDeciderMessage = MPFBaseUtil.createMockLegacyMessage(MPFBaseUtil
                .createMockParentDeciderMessage(context.log(), legacyResponseMessage, false));

        when(mpfs3Helper.getMPFMessageFromS3(eq(MessageKeyUtils.determineS3MessageKey(parentDeciderMessage)), any(ContextLogger.class)))
                .thenReturn(Single.just(createMockGetObjectResponse(Json.encode(parentDeciderMessage), VERSION_ID)));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(legacyResponseIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(1).getMessageType(), DECIDER_RESPONSE_MESSAGE_TYPE));
    }

    @Test
    public void deciderResponseSendRequestUpdateContextTest() {
        when(eventHeaders.ownerId()).thenReturn(OWNER_ID_2);
        when(eventHeaders.contextualOwner()).thenReturn(OWNER_ID_2);
        when(((CoreHeadersImpl) eventHeaders).getAuthZToken()).thenReturn(AUTHZ_TOKEN_2);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getMessageService(),
                        "app-name:activity-service:v1"))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(0).getMessageService(),
                        "app-name:decider-service-one:v1"))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(1).getMessageService(),
                        "app-name:decider-service:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(1).getMessageType(),
                        DECIDER_RESPONSE_MESSAGE_TYPE))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContext()
                        .getAuthzToken().equals(AUTHZ_TOKEN_2))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContextualOwner()
                        .equals(OWNER_ID_2))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContext()
                        .getOwnerId().equals(OWNER_ID_2))
                .assertValue(messages -> ((Message) messages.get(0)).getStack().get(1).getOwnerId().equals(OWNER_ID))
                .assertValue(messages -> ((Message) messages.get(0)).getStack().get(1).getMessageProcessingId()
                        .equals(responseMessage.getStack().get(responseMessage.getStack().size() - 1)
                                .getMessageProcessingId()));
    }

    @Test
    public void deciderResponseSendRequestMessageOptionsTest() {
        String pnwId = "testPnwId";
        int maxRetries = 10;
        int parkAndBackoff = 100;
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(new MessageOptions()
                                .withHeadersOverride(new EventClientRx.HeadersOverride().withProcessNetworkId(pnwId))
                                .withRetrialConfiguration(new MessageRetrialConfiguration()
                                        .withMaxRetryCount(maxRetries).withParkBackOffInSeconds(parkAndBackoff))
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME)
                                        .withFailOnInvalidPartitionGroup(true)
                                        .withPartitionKey(PARTITION_KEY))))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(1).getMessageType(), DECIDER_RESPONSE_MESSAGE_TYPE))
                .assertValue(value -> pnwId.equals(((Message) value.get(0)).getContext().getHeaders().getProcessNetworkId()))
                .assertValue(value -> maxRetries == ((Message) value.get(0)).getRetrialConfiguration().getMaxRetryCount())
                .assertValue(value -> parkAndBackoff == ((Message) value.get(0)).getRetrialConfiguration().getParkBackOffInSeconds())
                .assertValue(value -> ((Message) value.get(0)).getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup())
                .assertValue(value -> PARTITION_GROUP_NAME.equals(((Message) value.get(0)).getPartitionGroupConfiguration().getPartitionGroupName()))
                .assertValue(value -> PARTITION_KEY.equals(((Message) value.get(0)).getPartitionGroupConfiguration().getPartitionKey()))
                .assertValue(value -> PARENT_PARTITION_GROUP_NAME.equals(((Message) value.get(0)).getPartitionGroupConfiguration().getResponsePartitionGroupName()))
                .assertValue(value -> PARENT_PARTITION_KEY.equals(((Message) value.get(0)).getPartitionGroupConfiguration().getResponsePartitionKey()));
    }

    @Test
    public void deciderRequestSendTimerRequestPartitionGroupConfigTest() {
        String timerName = "timerRequest";
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withTimer(new TLTimerMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withTimerName(timerName)
                        .withMsUntilExecute(5000)
                        .withMessageOptions(new MessageOptions()
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME)
                                        .withFailOnInvalidPartitionGroup(true)
                                        .withPartitionKey(PARTITION_KEY)
                                        .withResponsePartitionGroupName(PARTITION_GROUP_NAME2)
                                        .withResponsePartitionKey(PARTITION_KEY2))))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);

        assertTimerRequestPartitionGroupConfig(returnSuccess, mpfIntermediateMessage,
                PARTITION_GROUP_NAME, PARTITION_KEY, PARTITION_GROUP_NAME2, PARTITION_KEY2, true);
    }

    @Test
    public void deciderRequestSendTimerRequestDefaultPartitionGroupConfigTest() {
        String timerName = "timerRequest";
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withTimer(new TLTimerMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withTimerName(timerName)
                        .withMsUntilExecute(5000)
                        .withMessageOptions(new MessageOptions()
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME)
                                        .withFailOnInvalidPartitionGroup(true)
                                        .withPartitionKey(PARTITION_KEY))))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);

        assertTimerRequestPartitionGroupConfig(returnSuccess, mpfIntermediateMessage,
                PARTITION_GROUP_NAME, PARTITION_KEY,
                message.getPartitionGroupConfiguration().getPartitionGroupName(),
                message.getPartitionGroupConfiguration().getPartitionKey(), true);
    }

    @Test
    public void deciderResponseSendTimerRequestPartitionGroupConfigTest() {
        String timerName = "timerRequest";
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withTimer(new TLTimerMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withTimerName(timerName)
                        .withMsUntilExecute(5000)
                        .withMessageOptions(new MessageOptions()
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME)
                                        .withFailOnInvalidPartitionGroup(true)
                                        .withPartitionKey(PARTITION_KEY)
                                        .withResponsePartitionGroupName(PARTITION_GROUP_NAME2)
                                        .withResponsePartitionKey(PARTITION_KEY2))))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);

        assertTimerRequestPartitionGroupConfig(returnSuccess, responseMpfIntermediateMessage,
                PARTITION_GROUP_NAME, PARTITION_KEY, PARTITION_GROUP_NAME2, PARTITION_KEY2, true);
    }

    @Test
    public void deciderResponseSendTimerRequestDefaultPartitionGroupConfigTest() {
        String timerName = "timerRequest";
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withTimer(new TLTimerMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withTimerName(timerName)
                        .withMsUntilExecute(5000))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);

        assertTimerRequestPartitionGroupConfig(returnSuccess, responseMpfIntermediateMessage,
                null, null,
                parentDeciderMessage.getPartitionGroupConfiguration().getPartitionGroupName(),
                parentDeciderMessage.getPartitionGroupConfiguration().getPartitionKey(), false);
    }

    /**
     * Asserts the partition group configuration for a timer request given a mocked decider return
     *
     * @param deciderReturn                       Decider response that sends a timer request
     * @param incomingMessage                     Incoming intermediate message
     * @param expectedPartitionGroup              The expected partition group name.
     * @param expectedPartitionKey                The expected partition key.
     * @param expectedResponsePartitionGroup      The expected response partition group name.
     * @param expectedResponsePartitionKey        The expected response partition key.
     * @param expectedFailOnInvalidPartitionGroup Expected value for failOnInvalidPartitionGroup
     */
    private void assertTimerRequestPartitionGroupConfig(TLDeciderReturnV2 deciderReturn,
                                                        MPFIntermediateMessageV2 incomingMessage,
                                                        String expectedPartitionGroup,
                                                        String expectedPartitionKey,
                                                        String expectedResponsePartitionGroup,
                                                        String expectedResponsePartitionKey,
                                                        boolean expectedFailOnInvalidPartitionGroup) {
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(deciderReturn));

        dnpDeciderProcessorRx
                .processMessage(incomingMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> null == ((Message) value.get(0)).getMessageService())
                .assertValue(value -> {
                    MessageServiceManagerTimerMessagePayloadV5 timerPayload = decodeSubmitTimerPayloadV5((Message) value.get(0));
                    TimerJsonData jsonBlob = Json.decodeValue(timerPayload.getData().getJsonBlob(), TimerJsonData.class);
                    assertEquals(expectedPartitionGroup, jsonBlob.getPartitionGroupConfiguration().getPartitionGroupName());
                    assertEquals(expectedPartitionKey, jsonBlob.getPartitionGroupConfiguration().getPartitionKey());
                    assertEquals(expectedResponsePartitionGroup,
                            jsonBlob.getPartitionGroupConfiguration().getResponsePartitionGroupName());
                    assertEquals(expectedResponsePartitionKey,
                            jsonBlob.getPartitionGroupConfiguration().getResponsePartitionKey());
                    assertEquals(expectedFailOnInvalidPartitionGroup,
                            jsonBlob.getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup());
                    assertEquals(timerPayload.getData().getTimerName(), ((Message) value.get(0)).getPartitionGroupConfiguration().getPartitionKey());
                    return true;
                });
    }

    @Test
    public void deciderResponsePublishFactMessageOptionsTest() {
        String pnwId = "testPnwId";
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(new MessageOptions()
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME2)
                                        .withPartitionKey(PARTITION_KEY2))))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(new MessageOptions()
                                .withHeadersOverride(new EventClientRx.HeadersOverride().withProcessNetworkId(pnwId))
                                .withPartitionGroupConfiguration(new PartitionGroupConfiguration()
                                        .withPartitionGroupName(PARTITION_GROUP_NAME)
                                        .withPartitionKey(PARTITION_KEY))))
                .withTimer(new TLTimerMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload())
                        .withTimerName("responsePublishTimerFact")
                        .withMsUntilExecute(30000))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        String expectedFactParentProcessingId =
                responseMessage.getStack().get(responseMessage.getStack().size() - 1).getMessageProcessingId();
        String expectedResponseParentProcessingId =
                responseMessage.getStack().get(responseMessage.getStack().size() - 2).getMessageProcessingId();

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> value.size() == 3)
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getMessageType(), FACT_MESSAGE_TYPE))
                .assertValue(value -> pnwId.equals(((Message) value.get(0)).getContext().getHeaders().getProcessNetworkId()))
                .assertValue(value -> PARTITION_GROUP_NAME.equals(((Message) value.get(0))
                        .getPartitionGroupConfiguration().getPartitionGroupName()))
                .assertValue(value -> PARTITION_KEY.equals(((Message) value.get(0))
                        .getPartitionGroupConfiguration().getPartitionKey()))
                .assertValue(value -> !((Message) value.get(0))
                        .getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup())
                .assertValue(value -> ((Message) value.get(0)).getParentProcessingId()
                        .equals(expectedFactParentProcessingId))
                .assertValue(value -> ((Message) value.get(1)).getParentProcessingId()
                        .equals(expectedResponseParentProcessingId))
                .assertValue(value -> ((Message) value.get(2)).getParentProcessingId()
                        .equals(expectedFactParentProcessingId))
                .assertValue(value -> PARENT_RESPONSE_PARTITION_GROUP_NAME.equals(((Message) value.get(1))
                        .getPartitionGroupConfiguration().getPartitionGroupName()))
                .assertValue(value -> PARENT_RESPONSE_PARTITION_KEY.equals(((Message) value.get(1))
                        .getPartitionGroupConfiguration().getPartitionKey()))
                .assertValue(value -> !((Message) value.get(0))
                        .getPartitionGroupConfiguration().getFailOnInvalidPartitionGroup())
                .assertValue(value -> ((Message) value.get(1)).getS3Details().getRequestDetails().getRequestMessageType()
                        .equals(parentDeciderMessage.getMessageType()))
                .assertValue(value -> ((Message) value.get(1)).getS3Details().getRequestDetails().getRequestPayloadSchemaName()
                        .equals(parentDeciderMessage.getPayloadSchemaName()))
                .assertValue(value -> ((Message) value.get(1)).getS3Details().getRequestDetails().getRequestPayload()
                        .equals(parentDeciderMessage.getPayload()))
                .assertValue(value -> ((Message) value.get(1)).getS3Details().getRequestDetails().getRequestMessageService()
                        .equals(parentDeciderMessage.getMessageService()))
                .assertValue(value -> ((Message) value.get(1)).getS3Details().getRequestDetails().getRequestMessageClass()
                        .equals(parentDeciderMessage.getMessageClass()))
                .assertValue(value -> ((Message) value.get(1)).getS3Details().getRequestDetails()
                        .getRequestPartitionGroupConfiguration().getPartitionGroupName()
                        .equals(parentDeciderMessage.getPartitionGroupConfiguration().getPartitionGroupName()))
                .assertValue(value -> ((Message) value.get(1)).getS3Details().getRequestDetails()
                        .getRequestPartitionGroupConfiguration().getPartitionKey()
                        .equals(parentDeciderMessage.getPartitionGroupConfiguration().getPartitionKey()))
                .assertValue(value -> ((Message) value.get(1)).getS3Details().getRequestDetails()
                        .getRequestPartitionGroupConfiguration().getResponsePartitionGroupName()
                        .equals(parentDeciderMessage.getPartitionGroupConfiguration().getResponsePartitionGroupName()))
                .assertValue(value -> ((Message) value.get(1)).getS3Details().getRequestDetails()
                        .getRequestPartitionGroupConfiguration().getResponsePartitionKey()
                        .equals(parentDeciderMessage.getPartitionGroupConfiguration().getResponsePartitionKey()))
                .assertValue(value -> !((Message) value.get(1)).getS3Details().getRequestDetails()
                        .getRequestPartitionGroupConfiguration().getFailOnInvalidPartitionGroup())
                .assertValue(value -> ((Message) value.get(1)).getS3Details().getRequestDetails().getRequestMessageContext().getPublishingOwnerId()
                        .equals(parentDeciderMessage.getContext().getPublishingOwnerId()));

        assertEquals(MPFMessageState.COMPLETED, responseMpfIntermediateMessage.getMessageStateHolder().getMessageState());
    }

    @Test
    public void deciderResponseInvalidMultiRegionRequestTest() {
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage("Invalid messageType " + DECIDER_MESSAGE_TYPE + " for decider handler response.");
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class),
                anyString());
        verify(mpfs3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
    }

    @Test
    public void deciderResponseEmptyButStackHasEntryTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2());

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFIllegalArgumentException.class)
                .assertError(err -> err.getMessage().equals("messageType on outgoing response is empty"));
    }

    @Test
    public void deciderResponseEmptyPayloadTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2().withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFIllegalArgumentException.class)
                .assertError(err -> err.getMessage().equals("payload on outgoing response is empty"));
    }

    @Test
    public void responseSendDeciderResponseEmptyPayloadTest() {
        int expectedStackSize = responseMessage.getStack().size();
        String expectedLastMessageService = responseMessage.getStack().get(expectedStackSize - 1).getMessageService();
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2().withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFIllegalArgumentException.class)
                .assertError(err -> err.getMessage().equals("payload on outgoing response is empty"));
        assertEquals(expectedStackSize, capturedStack.size());
        assertEquals(expectedLastMessageService, capturedStack.get(capturedStack.size() - 1).getMessageService());
    }

    @Test
    public void deciderResponseEmptyAndStackIsEmptyTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2());

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        mpfIntermediateMessage.getMessage().setStack(Collections.emptyList());
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void deciderResponseEmptyAndSendsDecoupledRequests() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2()
                .withSendNoResponse(true)
                .withPayload(new MessagePayload())
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withMessageService(DECIDER_MESSAGE_SERVICE));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenAnswer(invocation -> {
                    updateIntermediateMessageHeadersForDecoupled(mpfIntermediateMessage);
                    return Single.just(returnSuccess);
                });

        mpfIntermediateMessage.getMessage().setStack(Collections.emptyList());

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).isSendNoResponse())
                .assertValue(val -> ((Message) val.get(0)).getStack().isEmpty())
                .assertValue(val -> ((Message) val.get(0)).getMessageType().equals(DECIDER_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService().equals(DECIDER_MESSAGE_SERVICE))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getLicensePlate().equals("qwerty-qwertz-azerty"))
                .assertValue(val -> !((Message) val.get(0)).getContext().getHeaders().getStack().containsKey("5"))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getStack().containsKey("3"))
                .assertValue(val -> !((Message) val.get(0)).getContext().getHeaders().getStack().containsValue("headerStackEntry7"))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getStack().containsValue("headerStackEntry11"));

        assertEquals(MPFMessageState.COMPLETED, mpfIntermediateMessage.getMessageStateHolder().getMessageState());
    }

    @Test
    public void deciderRequestAndSendsDecoupledRequest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.withRequest(new TLRequestMessageV2()
                        .withSendNoResponse(true)
                        .withPayload(new MessagePayload())
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE))
                .withRequest(new TLRequestMessageV2()
                        .withPayload(new MessagePayload())
                        .withMessageService(DECIDER_MESSAGE_SERVICE)
                        .withMessageType(DECIDER_MESSAGE_TYPE));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenAnswer(invocation -> {
                    updateIntermediateMessageHeadersForDecoupled(mpfIntermediateMessage);
                    return Single.just(returnSuccess);
                });

        mpfIntermediateMessage.getMessage().setStack(Collections.emptyList());

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.size() == 2)
                .assertValue(val -> ((Message) val.get(0)).isSendNoResponse())
                .assertValue(val -> ((Message) val.get(0)).getStack().isEmpty())
                .assertValue(val -> ((Message) val.get(0)).getMessageType().equals(DECIDER_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).getMessageService().equals(DECIDER_MESSAGE_SERVICE))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getLicensePlate().equals("qwerty-qwertz-azerty"))
                .assertValue(val -> !((Message) val.get(0)).getContext().getHeaders().getStack().containsKey("5"))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getStack().containsKey("3"))
                .assertValue(val -> !((Message) val.get(0)).getContext().getHeaders().getStack().containsValue("headerStackEntry7"))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getStack().containsValue("headerStackEntry11"))

                .assertValue(val -> ((Message) val.get(1)).getContext().getHeaders().getLicensePlate().equals("qwerty-qwertz-qzerty-zxcvb-azerty"))
                .assertValue(val -> ((Message) val.get(1)).getContext().getHeaders().getStack().containsKey("5"))
                .assertValue(val -> ((Message) val.get(1)).getContext().getHeaders().getStack().containsValue("headerStackEntry7"))
                .assertValue(val -> ((Message) val.get(1)).getContext().getHeaders().getStack().containsValue("headerStackEntry11"));
    }

    @Test
    public void ignoreDuplicateAndSendsDecoupledRequestAndFact() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE);
        returnSuccess.withRequest(new TLRequestMessageV2()
                        .withSendNoResponse(true)
                        .withPayload(new MessagePayload())
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE))
                .withFact(new TLFactMessageV2()
                        .withPayload(new MessagePayload())
                        .withMessageType(FACT_MESSAGE_TYPE));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenAnswer(invocation -> {
                    updateIntermediateMessageHeadersForDecoupled(mpfIntermediateMessage);
                    return Single.just(returnSuccess);
                });

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.size() == 2)
                .assertValue(val -> ((Message) val.get(0)).getStack().isEmpty())
                .assertValue(val -> ((Message) val.get(0)).getMessageType().equals(FACT_MESSAGE_TYPE))
                .assertValue(val -> Objects.isNull(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getLicensePlate().equals("qwerty-qwertz-qzerty-zxcvb-azerty"))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getStack().containsKey("5"))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getStack().containsValue("headerStackEntry7"))
                .assertValue(val -> ((Message) val.get(0)).getContext().getHeaders().getStack().containsValue("headerStackEntry11"))

                .assertValue(val -> ((Message) val.get(1)).getMessageType().equals(DECIDER_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(1)).getMessageService().equals(DECIDER_MESSAGE_SERVICE))
                .assertValue(val -> ((Message) val.get(1)).getStack().isEmpty())
                .assertValue(val -> ((Message) val.get(1)).isSendNoResponse())
                .assertValue(val -> ((Message) val.get(1)).getContext().getHeaders().getLicensePlate().equals("qwerty-qwertz-azerty"))
                .assertValue(val -> !((Message) val.get(1)).getContext().getHeaders().getStack().containsKey("5"))
                .assertValue(val -> ((Message) val.get(1)).getContext().getHeaders().getStack().containsKey("3"))
                .assertValue(val -> !((Message) val.get(1)).getContext().getHeaders().getStack().containsValue("headerStackEntry7"))
                .assertValue(val -> ((Message) val.get(1)).getContext().getHeaders().getStack().containsValue("headerStackEntry11"));
        verify(logger).warn("{} message with key {} is suspected to be a "
                        + "duplicate and will skip sending out any coupled request/response messages.",
                message.getMessageClass(), message.getS3MessageKey());
        assertNull(mpfIntermediateMessage.getMessageStateHolder().getMessageState());
        assertNull(mpfIntermediateMessage.getMessage().getMessageState());
    }

    @Test
    public void ignoreDuplicateAndSendsDecoupledTimerRequestAndFact() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE);
        returnSuccess.withTimer(new TLTimerMessageV2()
                        .withSendNoResponse(true)
                        .withPayload(new MessagePayload())
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE)
                        .withTimerName("decoupled-timer-request-ignore-duplicate")
                        .withMsUntilExecute(5000))
                .withTimer(new TLTimerMessageV2()
                        .withPayload(new MessagePayload())
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withTimerName("timer-fact-ignore-duplicate")
                        .withMsUntilExecute(5000));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenAnswer(invocation -> {
                    updateIntermediateMessageHeadersForDecoupled(mpfIntermediateMessage);
                    return Single.just(returnSuccess);
                });

        TestObserver<List<MPFPayloadBase>> observedMessages = dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.size() == 2)
                .assertValue(val -> ((Message) val.get(0)).getMessageType().equals(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(val -> ((Message) val.get(1)).getMessageType().equals(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE));
        List<Message> outgoingMessages = observedMessages.values().get(0).stream()
                .map(msg -> (Message) msg).collect(Collectors.toList());
        assertTrue(outgoingMessages.stream().map(MPFBaseUtil::decodeSubmitTimerPayloadV5)
                .map(timerPayload -> timerPayload.getData().getMessageType())
                .collect(Collectors.toList())
                .containsAll(List.of(FACT_MESSAGE_TYPE, DECIDER_MESSAGE_TYPE)));
        List<String> messageServices = outgoingMessages.stream().map(MPFBaseUtil::decodeSubmitTimerPayloadV5)
                .map(payload -> payload.getData().getJsonBlob())
                .map(MPFBaseUtil::decodeTimerJsonBlob)
                .map(TimerJsonData::getMessageService)
                .collect(Collectors.toList());
        assertTrue(messageServices.contains(DECIDER_MESSAGE_SERVICE));
        assertTrue(messageServices.contains(null));
        verify(logger).warn("{} message with key {} is suspected to be a "
                        + "duplicate and will skip sending out any coupled request/response messages.",
                message.getMessageClass(), message.getS3MessageKey());
        assertNull(mpfIntermediateMessage.getMessageStateHolder().getMessageState());
        assertNull(mpfIntermediateMessage.getMessage().getMessageState());
    }

    @Test
    public void testTransactionWorkflowEmptyResponseValidWhenPaused() {
        TLDeciderReturnV2 returnFailure = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2());
        returnFailure.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnFailure));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(error -> Strings.CS.equals(
                        "messageType on outgoing response is empty", error.getMessage()));

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2().withMessageType(TRANSACTION_WORKFLOW_PAUSE_TYPE));
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(List::isEmpty);
    }

    @Test
    public void deciderResponseNonEmptyContextVariablesTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2());
        returnSuccess.withContextVariable("Key", "Value");

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(err -> err instanceof MPFIllegalArgumentException);
    }

    @Test
    public void deciderRequestRecurringTimerRequestTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.withTimer(new TLTimerMessageV2()
                .withRecurInterval(1)
                .withRecurIntervalType(TimeUnit.DAYS)
                .withPayload(new MessagePayload())
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withMessageService(DECIDER_MESSAGE_SERVICE)
                .withTimerName("recurringTimerRequest")
                .withMsUntilExecute(1000));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class);
    }

    @Test
    public void deciderResponseLoopPreventionTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(DECIDER_MESSAGE_TYPE);
        requestMessage.setMessageService(DECIDER_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertError(err -> err.getMessage().contains("Invalid messageType"));
    }

    @Test
    public void deciderTranslatePositiveTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        requestMessage.setPayload(messagePayload);
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getPayload(), "hello apt"));
    }

    @Test
    public void disableTranslateFlagTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        requestMessage.setPayload(messagePayload);
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(disableTranslateDeciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        disableTranslateDnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getPayload(), k1));
    }

    @Test
    public void noDecisionMessageFailureTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class);
    }

    @Test
    public void deciderInvalidPresignedUrlFailureTest() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(originalPayload))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(originalPayload));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        PowerMockito.when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                        anyString(), any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.error(new MPFBadRequestException("Failed to copy presigned url field")));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage("Failed to copy presigned url field");

        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        verify(deciderMessageHandlerRx, times(1)).processMessage(any(), any());
        verifyStatic(MPFErrorHandlingUtil.class, times(1));
        MPFErrorHandlingUtil.handleMessageError(same(mpfIntermediateMessage), eq(message.getStack()), anyMap(),
                any(ModuleContext.class), anyBoolean(), any(MPFBadRequestException.class), any(MPFS3Helper.class));
    }

    @Test
    public void deciderRetryablePresignedUrlFailureTest() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(originalPayload))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(originalPayload));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        PowerMockito.when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                        anyString(), any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.error(new RetryableException("Failed to copy presigned url field")));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(RetryableException.class)
                .assertErrorMessage("Failed to copy presigned url field");

        verify(mpfs3Helper, times(4)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        verify(deciderMessageHandlerRx, times(4)).processMessage(any(), any());
        verifyStatic(MPFErrorHandlingUtil.class, times(1));
        MPFErrorHandlingUtil.handleMessageError(same(mpfIntermediateMessage), eq(message.getStack()), anyMap(),
                any(ModuleContext.class), anyBoolean(), any(RetryableException.class), any(MPFS3Helper.class));
    }

    @Test
    public void transientExceptionFailureTestOld() {
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException("Expected")));

        dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFRetryableException.class);
        verify(deciderMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                .processMessage(any(), any());
    }

    @Test
    public void transientExceptionFailureTest() {
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new RetryableException("Expected")));
        String expectedEntry = "local|application-manager|ammodule|app-name:decider:v1|app-name:decider-service:v1";

        dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(RetryableException.class);
        verify(deciderMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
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
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new RetryableException("Expected")));
        List<PresignedUrlTestClass> mockPresignedUrlPayloads =
                MPFBaseUtil.createMockTlObjectsWithPresignedUrls(EnvironmentUtils.getMessageRetries() + 1);
        PowerMockito.when(mpfs3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                        anyString(), anyBoolean()))
                 .thenReturn(Single.just(Json.encode(mockPresignedUrlPayloads.get(0))))
                .thenReturn(Single.just(Json.encode(mockPresignedUrlPayloads.get(1))))
                .thenReturn(Single.just(Json.encode(mockPresignedUrlPayloads.get(2))))
                .thenReturn(Single.just(Json.encode(mockPresignedUrlPayloads.get(3))));
        ArgumentCaptor<SingleMessage<TLObject>> singleMessageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        mpfIntermediateMessage.getMessage().setPayload(mpfS3Payload);
        when(deciderMessageHandlerRx.processMessage(any(), singleMessageCaptor.capture()))
                    .thenReturn(Single.error(new RetryableException("Expected")));

        dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(RetryableException.class);
        verify(deciderMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                .processMessage(any(), any());
        verify(mpfs3Helper, times(EnvironmentUtils.getMessageRetries() + 1))
                .generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(), anyString(), anyBoolean());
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
    public void transientExceptionFailureTest_responseMessage() {
        int expectedStackSize = responseMessage.getStack().size();
        String expectedLastMessageService = responseMessage.getStack().get(expectedStackSize - 1).getMessageService();
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new RetryableException("Expected")));

        dnpDeciderProcessorRx.processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(RetryableException.class);
        verify(deciderMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                .processMessage(any(), any());
        assertEquals(expectedStackSize, capturedStack.size());
        assertEquals(expectedLastMessageService, capturedStack.get(capturedStack.size() - 1).getMessageService());
    }

    @Test
    public void customRetryableExceptionTest() {
        mockStatic(EnvironmentUtils.class);
        when(EnvironmentUtils.getMpfRetryableExceptions())
                .thenReturn(List.of("com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException"));
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new ServiceTemporaryUnavailableException("en", Maps.newHashMap())));

        dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(ServiceTemporaryUnavailableException.class);
        verify(deciderMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                .processMessage(any(), any());
    }

    @Test
    public void childCustomRetryableExceptionTest() {
        mockStatic(EnvironmentUtils.class);
        when(EnvironmentUtils.getMpfRetryableExceptions())
                .thenReturn(List.of("com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException"));
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new ChildServiceTemporaryUnavailableException("en", Maps.newHashMap())));
        dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage ,mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(ChildServiceTemporaryUnavailableException.class);
        verify(deciderMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                .processMessage(any(), any());
    }

    @Test
    public void permanentExceptionFailureTest() {
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFBadRequestException("PERMANENT_ERROR_MESSAGE", new HashMap<>())));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage("PERMANENT_ERROR_MESSAGE");


        verify(deciderMessageHandlerRx, times(1))
                .processMessage(any(), any());
    }

    @Test
    public void handlerThrowExceptionFailureTest() {
        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(IllegalStateException.class)
                .assertErrorMessage("Illegal State");

        verify(deciderMessageHandlerRx, times(4))
                .processMessage(any(), any());
    }

    @Test
    public void retryableByDefaultTestEmConfig() {
        Whitebox.setInternalState(MPFErrorHandlingUtil.class, "DEFAULT_NON_RETRYABLE_EXCEPTIONS",
                "java.lang.IllegalStateException");
        PowerMockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new IllegalStateException("Expected")));

        var configMap = moduleContext.getConfigMap();
        configMap.put(IS_RETRYABLE_BY_DEFAULT, true);
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(IllegalStateException.class)
                .assertErrorMessage("Expected");

        Whitebox.setInternalState(MPFErrorHandlingUtil.class, "DEFAULT_NON_RETRYABLE_EXCEPTIONS", "");

        verify(deciderMessageHandlerRx, times(1))
                .processMessage(any(), any());
    }

    @Test
    public void retryableByDefaultTestMPFNonRetryableException() {
        PowerMockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new NonRetryableException("Expected")));

        var configMap = moduleContext.getConfigMap();
        configMap.put(IS_RETRYABLE_BY_DEFAULT, true);
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(NonRetryableException.class)
                .assertErrorMessage("Expected");

        verify(deciderMessageHandlerRx, times(1))
                .processMessage(any(), any());
    }

    @Test
    public void retryableByDefaultTestAppConfig() {
        PowerMockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new IllegalStateException("Expected")));

        var configMap = moduleContext.getConfigMap();
        configMap.put(IS_RETRYABLE_BY_DEFAULT, true);
        configMap.put(MPF_NON_RETRYABLE_EXCEPTIONS, "java.lang.IllegalStateException");
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(IllegalStateException.class)
                .assertErrorMessage("Expected");

        verify(deciderMessageHandlerRx, times(1))
                .processMessage(any(), any());
    }

    @Test
    public void invalidResponseMessageFailureTest () {
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(new TLDeciderReturnV2()
                        .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE)
                        .withRequest(new TLRequestMessageV2().withPayload(new MessagePayload()))));

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFIllegalArgumentException.class, "messageType on outgoing response is empty");

        Mockito.verify(deciderMessageHandlerRx)
                .processMessage(any(), any());
    }

    @Test
    public void deciderResponseMessageContextualOwnerAndAuthzTokenRestoredTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService(DECIDER_MESSAGE_SERVICE_ONE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setRequestList(List.of(requestMessage));

        when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        MPFIntermediateMessageV2 mockResponseIntermediateMessageV2 = new MPFIntermediateMessageV2(responseMessage, contextReqs)
                .withContextLogger(logger)
                .withUpdatedHeader(responseMessage.getContext().getHeaders());
        String originalAuthzToken = responseMessage.getContext().getHeaders().getContext().getAuthzToken();
        String newContextualOwner = "newContextualOwner";
        String newAuthzToken = "newAuthzToken";
        mockResponseIntermediateMessageV2.getUpdatedHeader().setContextualOwner(newContextualOwner);
        mockResponseIntermediateMessageV2.getUpdatedHeader().getContext().setAuthzToken(newAuthzToken);
        assertFalse(mockResponseIntermediateMessageV2.getOriginalContextualOwner().isPresent());
        assertFalse(mockResponseIntermediateMessageV2.getOriginalAuthzToken().isPresent());

        TestObserver<List<MPFPayloadBase>> msgList = dnpDeciderProcessorRx
                .processMessage(mockResponseIntermediateMessageV2,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        assertTrue(mockResponseIntermediateMessageV2.getOriginalContextualOwner().isPresent());
        assertEquals(CONTEXTUAL_OWNER_ID, mockResponseIntermediateMessageV2.getOriginalContextualOwner().get());
        assertEquals(CONTEXTUAL_OWNER_ID, mockResponseIntermediateMessageV2.getUpdatedHeader().getContextualOwner());
        assertEquals(originalAuthzToken, mockResponseIntermediateMessageV2.getOriginalAuthzToken().get());
        assertEquals(originalAuthzToken, mockResponseIntermediateMessageV2.getUpdatedHeader().getContext().getAuthzToken());
        assertFalse(msgList.values().isEmpty());
        List<MPFPayloadBase> values = msgList.values().get(0);
        assertFalse(values.isEmpty());
        Message outgoingMsg = (Message) values.get(0);
        assertEquals(CONTEXTUAL_OWNER_ID, outgoingMsg.getContext().getHeaders().getContextualOwner());
        assertEquals(originalAuthzToken, outgoingMsg.getContext().getHeaders().getContext().getAuthzToken());
    }

    @TLMessageHandler(
            messageType = "app-name:decider:v1",
            messageService = "app-name:decider-service:v1"
    )
    public static class Decider implements TLDeciderMessageHandlerRxV2<SingleMessage<TLObject>> {

        @Override
        public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx, SingleMessage<TLObject> payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app-name:decider:v1",
            messageService = "app-name:decider-service:v1",
            disableTranslation = true
    )
    public static class DisableTranslateDecider implements TLDeciderMessageHandlerRxV2<SingleMessage<TLObject>> {

        @Override
        public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx, SingleMessage<TLObject> payload) {
            return null;
        }
    }

    public static class ChildServiceTemporaryUnavailableException extends ServiceTemporaryUnavailableException {
        ChildServiceTemporaryUnavailableException(String resourceKey, Map<String, String> errorArgs) {
            super(resourceKey, errorArgs);
        }
    }

    /*************************
     * Util methods
     *************************/

    private String getS3IdForMessage() {
        return message.getMessageProcessingId();
    }

    private long getProcessingStartedTimeForMessage() {
        return message.getMessageProcessingStartedTime();
    }
}
