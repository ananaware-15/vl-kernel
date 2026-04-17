/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.childlist.MessageErrorDetails;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMPFDeciderErrorHandler;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFException;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.Data;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv2.EnvironmentManagerMpfErrorPayloadV2;
import com.tracelink.dnp.sdk.appregister.HandlerStyle;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.sdk.exceptions.MPFIllegalArgumentException;
import com.tracelink.dnp.sdk.exceptions.MPFPostProcessingException;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.handlers.messages.v2.error.TLDefaultMpfErrorHandler;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MessagePayload;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.utils.parser.JsonObject;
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
import org.junit.After;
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

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.DEFAULT_MAX_BACKOFF_IN_SECONDS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.AUTHZ_TOKEN_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE_ONE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE_PRESIGNED_URL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.EXPECTED_IO_THREAD_PREFIX;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.STACK_ENTRY_MP_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.VERSION_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.ENCOUNTERED_ERROR_DURING_ERROR_HANDLING;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.IS_RETRYABLE_BY_DEFAULT;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.shouldFailImmediately;
import static com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.verifyNew;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@RunWith(PowerMockRunner.class)
@PrepareForTest({
        JsonSchemaManager.class, MPFS3Helper.class, DnpBaseMessageProcessorV2.class, DnpDeciderErrorMessageProcessorRxV2.class
})
public class DnpErrorProcessorRxV2Test extends MPFTestBaseHelper {
    public static final String ERROR_MSG = "ErrorMsg";
    public static final String ERROR_CODE = "500";
    public static final String EXCEPTION_CLASS = "java.io.IOException";
    public static final String ERROR_LOCALIZATION_KEY = "en";
    private volatile TLErrorMessageHandlerRxV2<SingleMessage<TLObject>> errorMessageHandlerRx;
    private volatile DnpDeciderErrorMessageProcessorRxV2 dnpDeciderErrorMessageProcessorRxV2;
    private volatile DnpDeciderErrorMessageProcessorRxV2 customDeciderErrorMessageProcessorRxV2;
    private volatile TLErrorMessageHandlerRxV2<SingleMessage<TLObject>> customErrorDecider;
    private volatile TLErrorMessageHandlerRxV2<SingleMessage<MessagePayload>> handlerPayloadMessageHandlerRx;
    private volatile DnpDeciderErrorMessageProcessorRxV2 handlerPayloadMessageProcessorRx;
    private EventHeaders eventHeaders;
    private Message message;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private Message parentMessage;
    private Message grandParentMessage;
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";
    private MPFS3Helper mpfs3Helper;
    private ArgumentCaptor<Message> messageCaptor;
    private TestScheduler testScheduler;
    public static final String CUSTOM_TIMER_NAME = "CUSTOM_TIMER_NAME";
    public static final long CUSTOM_WAIT_INTERVAL = 150;
    private ContextLogger logger;
    private ConfigurationClient configurationClient;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DnpErrorProcessorRxV2Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DnpErrorProcessorRxV2Test.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        testScheduler = new TestScheduler();
        ClassLoader classLoader = mock(ClassLoader.class);
        Class clazz = EnvironmentManagerMpfErrorPayloadV2.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();
        init();
    }

    public void init() {
        super.init();
        errorMessageHandlerRx = mock(ErrorDecider.class);
        when(errorMessageHandlerRx.useDefaultRetry(any(DnpContextRx.class), any(SingleMessage.class))).thenReturn(false);
        when(errorMessageHandlerRx.preProcessErrorMessage(any(DnpContextRx.class), any(SingleMessage.class)))
                .thenReturn(Completable.complete());
        DnpContextRx context = mock(DnpContextRx.class);
        logger = mock(ContextLogger.class);
        configurationClient = mock(ConfigurationClient.class);
        when(configurationClient.getValue(anyString(), anyBoolean(), any(Class.class))).thenReturn(false);
        when(configurationClient.getValue(anyString(), anyLong(), any(Class.class))).thenReturn(DEFAULT_MAX_BACKOFF_IN_SECONDS);
        when(context.configuration()).thenReturn(configurationClient);
        Mockito.when(context.log()).thenReturn(logger);
        Headers headers = mock(Headers.class);
        eventHeaders = mock(EventHeadersImpl.class);
        MessageHeaders messageHeaders = mock(MessageHeaders.class);
        Mockito.when(context.headers()).thenReturn(headers);
        Mockito.when(context.headers().event()).thenReturn(eventHeaders);
        Mockito.when(context.headers().message()).thenReturn(messageHeaders);
        Mockito.when(context.headers().event().ownerId()).thenReturn(OWNER_ID);
        Mockito.when(context.headers().event().contextualOwner()).thenReturn(OWNER_ID);
        TransportClientRx transportClient = mock(TransportClientRx.class);
        EventClientRx eventClient = mock(EventClientRx.class);
        when(context.transport()).thenReturn(transportClient);
        when(transportClient.events()).thenReturn(eventClient);
        initGetModelObjectTreeMock("src/test/resources/data/mpf/getModeledObjectTree.json", eventClient);
        message = MPFBaseUtil.createMockErrorMessage(logger);
        message.setMessageError(new MessageError().withErrorMessage(ERROR_MSG).withErrorCode(ERROR_CODE)
                .withExceptionClass(EXCEPTION_CLASS).withErrorLocalizationKey(ERROR_LOCALIZATION_KEY));
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs).withContextLogger(logger);
        Mockito.when(messageHeaders.messageType()).thenReturn(message.getMessageType());
        parentMessage = MPFBaseUtil.createMockParentDeciderResponseMessage(logger, message);
        parentMessage.setMessageError(new MessageError().withErrorMessage(ERROR_MSG).withErrorCode(ERROR_CODE)
                .withExceptionClass(EXCEPTION_CLASS).withErrorLocalizationKey(ERROR_LOCALIZATION_KEY));
        parentMessage.setPayload(Json.encode(new EnvironmentManagerMpfErrorPayloadV2()
                .withData(new Data().withMessageProcessingStartedTime(Instant.now().getEpochSecond())
                        .withMessageProcessingId(message.getMessageProcessingId()))));
        Map<String, String> mockContextVariables = new HashMap<>();
        mockContextVariables.put("storedKey1", "storedValue1");
        mockContextVariables.put("storedKey2", "storedValue2");
        parentMessage.setContextVariables(mockContextVariables);

        grandParentMessage = MPFBaseUtil.createMockParentDeciderMessage(logger, parentMessage, true);
        mpfs3Helper = mock(MPFS3Helper.class);
        try {
            whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3Helper);
        } catch (Exception e) {
            fail("MPFS3Helper initialization failed: " + Arrays.toString(e.getStackTrace()));
        }

        messageCaptor = ArgumentCaptor.forClass(Message.class);
        when(mpfs3Helper.saveMPFMessageToS3(messageCaptor.capture(), anyString()))
                .thenReturn(Single.just(message.getS3MessageKey()));

        when(mpfs3Helper.getAndDecodeS3File(eq(parentMessage.getMessageProcessingId()),  nullable(String.class), any(ContextLogger.class)))
                .thenReturn(Single.just(parentMessage.withS3VersionId(VERSION_ID)));
        when(mpfs3Helper.getAndDecodeS3File(eq(parentMessage.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(parentMessage));

        when(mpfs3Helper.getAndDecodeS3File(eq(message.getMessageProcessingId()), nullable(String.class), any(ContextLogger.class)))
                .thenReturn(Single.just(message.withS3VersionId(VERSION_ID)));
        when(mpfs3Helper.getAndDecodeS3File(eq(message.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(message));

        when(mpfs3Helper.getAndDecodeS3File(eq(grandParentMessage.getMessageProcessingId()), nullable(String.class), any(ContextLogger.class)))
                .thenReturn(Single.just(grandParentMessage.withS3VersionId(VERSION_ID)));
        when(mpfs3Helper.getAndDecodeS3File(eq(grandParentMessage.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(grandParentMessage));

        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class)))
                .thenReturn(Single.just(parentMessage));

        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(), any(Message.class),
                any(ContextLogger.class))).thenReturn(Completable.complete());
        Mockito.when(mpfs3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                        anyString(), anyBoolean()))
                .thenAnswer(invocation -> Single.just(io.vertx.core.json.Json.encode(invocation.getArgument(1))));

        Vertx vertx = mock(Vertx.class);
        VertxTracer<TraceMessageOperationInformation, TLOperation> mockedTracer = mock(VertxTracer.class);
        VertxInternal vertxInternal = mock(VertxInternal.class);
        when(vertxInternal.tracer()).thenReturn(mockedTracer);
        when(vertx.getDelegate()).thenReturn(vertxInternal);
        JsonObject moduleConfig = mock(JsonObject.class);
        MessageHandler messageHandler = new MessageHandler();
        messageHandler.setHandlerType("error");
        messageHandler.setMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE);
        messageHandler.setMessageService(DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE);
        messageHandler.setHandlerStyle(HandlerStyle.RX);
        messageHandler.setHandlerVersion(2);
        messageHandler.setDisableTranslation(false);
        TLMessagePipeline pipeline = mock(TLMessagePipeline.class);
        when(pipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMaxMessageProcessingTimeInMins(1));
        TLMessagePipelineManager pipelineManager = mock(TLMessagePipelineManager.class);
        PowerMockito.when(pipelineManager.getModuleContext()).thenReturn(moduleContext);
        PowerMockito.when(pipelineManager.getContextLogger()).thenReturn(logger);
        when(pipelineManager.getMessagePipelines()).thenReturn(Collections.singletonList(pipeline));
        DnpMessageProcessorV2Builder messageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(errorMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(errorMessageHandlerRx))
                        .withApplicationCoordinator(applicationCoordinator)
                        .withPipelineManager(pipelineManager);
        dnpDeciderErrorMessageProcessorRxV2 = spy(new DnpDeciderErrorMessageProcessorRxV2(messageProcessorBuilder));

        handlerPayloadMessageHandlerRx = spy(HandlerPayloadNotification.class);
        DnpMessageProcessorV2Builder messageProcessorBuilderHandlerPayload =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(handlerPayloadMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(handlerPayloadMessageHandlerRx))
                        .withPipelineManager(pipelineManager);
        handlerPayloadMessageProcessorRx = spy(new DnpDeciderErrorMessageProcessorRxV2(messageProcessorBuilderHandlerPayload));

        customErrorDecider = spy(new CustomErrorDecider());
        DnpMessageProcessorV2Builder customMessageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(customErrorDecider)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(customErrorDecider))
                        .withApplicationCoordinator(applicationCoordinator)
                        .withPipelineManager(pipelineManager);

        customDeciderErrorMessageProcessorRxV2 = spy(new DnpDeciderErrorMessageProcessorRxV2(customMessageProcessorBuilder));

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());

        initTLBuilderMock(context, mpfIntermediateMessage);
        initTranslationMocks(message, context, logger);
    }

    @After
    public void clean() {
        RxJavaPlugins.setIoSchedulerHandler(null);
    }

    @Test
    public void handlerPayloadDecodeTest() {
        when(handlerPayloadMessageHandlerRx.processMessage(any(DnpContextRx.class), any()))
                .thenReturn(Single.just(new TLDeciderReturnV2()));
        handlerPayloadMessageProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<SingleMessage<MessagePayload>> messageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        verify(handlerPayloadMessageHandlerRx, times(1)).processMessage(any(DnpContextRx.class),
                messageCaptor.capture());
        SingleMessage<MessagePayload> messageToProcess = messageCaptor.getValue();
        assertEquals(messageToProcess.getPayload().getClass(), MessagePayload.class);
    }

    @Test
    public void handlerPayloadDecodeFallbackTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));
        returnSuccess.withContextVariable("TestKey1", "TestValue1");
        returnSuccess.withContextVariable("TestKey2", "TestValue2");

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<SingleMessage<TLObject>> messageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        verify(errorMessageHandlerRx, times(1)).processMessage(any(DnpContextRx.class),
                messageCaptor.capture());
        SingleMessage<TLObject> messageToProcess = messageCaptor.getValue();
        assertEquals(messageToProcess.getPayload().getClass(), EnvironmentManagerMpfErrorPayloadV2.class);
    }

    @Test
    public void errorPositiveTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));
        returnSuccess.withContextVariable("TestKey1", "TestValue1");
        returnSuccess.withContextVariable("TestKey2", "TestValue2");

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), ACTIVITY_MESSAGE_SERVICE))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), DECIDER_MESSAGE_SERVICE))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> mpfIntermediateMessage.getMessage().getStack()
                        .get(mpfIntermediateMessage.getMessage().getStack().size() - 1).getMessageProcessingId()
                        .equals(((Message) value.get(0)).getParentProcessingId()))
                .assertValue(value -> {
                    EnvironmentManagerMpfErrorPayloadV2 errorPayload = com.tracelink.dnp.utils.parser.Json
                            .convertValue(mpfIntermediateMessage.getDecodedPayload(), EnvironmentManagerMpfErrorPayloadV2.class).get();
                    return !errorPayload.getData().getMessageProcessingId().equals(((Message) value.get(0)).getMessageProcessingId());
                });

        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
        verify(mpfs3Helper, times(1)).getAndDecodeS3File(eq(parentMessage.getS3MessageKey()),
                any(ContextLogger.class));
        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(messageCaptor.capture(),
                eq(parentMessage.getS3MessageKey()));
        verify(errorMessageHandlerRx).useDefaultRetry(any(DnpContextRx.class), any(SingleMessage.class));
        verify(errorMessageHandlerRx).preProcessErrorMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(errorMessageHandlerRx, never()).createTimerName(any(SingleMessage.class));
        verify(errorMessageHandlerRx, never()).calculateWaitIntervalSecs(any(SingleMessage.class), anyInt(), anyLong());
        Message savedMessage = messageCaptor.getValue();
        assertEquals(savedMessage.getMessageProcessingId(), parentMessage.getMessageProcessingId());
        assertEquals(savedMessage.getS3MessageKey(), parentMessage.getS3MessageKey());
        assertEquals(savedMessage.getContextVariables().size(), 2);
        assertEquals(savedMessage.getContextVariables().get("TestKey1"), "TestValue1");
        assertEquals(savedMessage.getContextVariables().get("TestKey2"), "TestValue2");
        assertEquals(STACK_ENTRY_MP_ID, savedMessage.getParentProcessingId());
    }

    @Test
    public void errorThreadTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess)
                        .subscribeOn(Schedulers.newThread()));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .doOnSuccess(ign -> assertTrue(Thread.currentThread().getName().startsWith(EXPECTED_IO_THREAD_PREFIX)))
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> (((Message) value.get(0)).getMessageService().contains(ACTIVITY_MESSAGE_SERVICE)))
                .assertValue(value -> ((Message) value.get(0)).getStack().get(1).getMessageService().contains(DECIDER_MESSAGE_SERVICE))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> mpfIntermediateMessage.getMessage().getStack()
                        .get(mpfIntermediateMessage.getMessage().getStack().size() - 1).getMessageProcessingId()
                        .equals(((Message) value.get(0)).getParentProcessingId()))
                .assertValue(value -> {
                    EnvironmentManagerMpfErrorPayloadV2 errorPayload = com.tracelink.dnp.utils.parser.Json
                            .convertValue(mpfIntermediateMessage.getDecodedPayload(), EnvironmentManagerMpfErrorPayloadV2.class).get();
                    return !errorPayload.getData().getMessageProcessingId().equals(((Message) value.get(0)).getMessageProcessingId());
                });

        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
        verify(mpfs3Helper, times(1)).getAndDecodeS3File(eq(parentMessage.getS3MessageKey()),
                any(ContextLogger.class));
        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(messageCaptor.capture(),
                eq(parentMessage.getS3MessageKey()));
        verify(errorMessageHandlerRx).useDefaultRetry(any(DnpContextRx.class), any(SingleMessage.class));
        verify(errorMessageHandlerRx).preProcessErrorMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(errorMessageHandlerRx, never()).createTimerName(any(SingleMessage.class));
        verify(errorMessageHandlerRx, never()).calculateWaitIntervalSecs(any(SingleMessage.class), anyInt(), anyLong());
    }

    @Test
    public void errorPositiveNullStackTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));
        returnSuccess.withContextVariable("TestKey1", "TestValue1");
        returnSuccess.withContextVariable("TestKey2", "TestValue2");

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        mpfIntermediateMessage.getMessage().getContext().getHeaders().setStack(null);
        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> 1 == ((Message) value.get(0)).getContext().getHeaders().getStack().size())
                .assertValue(val -> "local|application-manager|ammodule|environment-manager:mpf-decider-error-message|app-name:decider-service:v1"
                        .equals(((Message) val.get(0)).getContext().getHeaders().getStack().get("0")));
    }

    @Test
    public void errorPositiveNullActionTypeTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setRequestList(List.of(requestMessage));
        returnSuccess.withContextVariable("TestKey1", "TestValue1");
        returnSuccess.withContextVariable("TestKey2", "TestValue2");
        returnSuccess.withFact(new TLFactMessageV2()
                .withMessageType(FACT_MESSAGE_TYPE)
                .withPayload(new MessagePayload()));

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(1)).getMessageService(), ACTIVITY_MESSAGE_SERVICE))
                .assertValue(value -> StringUtils.contains(((Message) value.get(1)).getStack().get(1).getMessageService(), DECIDER_MESSAGE_SERVICE))
                .assertValue(value -> ((Message) value.get(1)).getStack().size() == 2)
                .assertValue(value -> mpfIntermediateMessage.getMessage().getStack()
                        .get(mpfIntermediateMessage.getMessage().getStack().size() - 1).getMessageProcessingId()
                        .equals(((Message) value.get(1)).getParentProcessingId()))
                .assertValue(value -> {
                    EnvironmentManagerMpfErrorPayloadV2 errorPayload = com.tracelink.dnp.utils.parser.Json
                            .convertValue(mpfIntermediateMessage.getDecodedPayload(), EnvironmentManagerMpfErrorPayloadV2.class).get();
                    return !errorPayload.getData().getMessageProcessingId().equals(((Message) value.get(1)).getMessageProcessingId());
                });

        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
        verify(mpfs3Helper, times(1)).getAndDecodeS3File(eq(parentMessage.getS3MessageKey()),
                any(ContextLogger.class));
        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(messageCaptor.capture(),
                eq(parentMessage.getS3MessageKey()));
        verify(errorMessageHandlerRx).useDefaultRetry(any(DnpContextRx.class), any(SingleMessage.class));
        verify(errorMessageHandlerRx).preProcessErrorMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(errorMessageHandlerRx, never()).createTimerName(any(SingleMessage.class));
        verify(errorMessageHandlerRx, never()).calculateWaitIntervalSecs(any(SingleMessage.class), anyInt(), anyLong());
        Message savedMessage = messageCaptor.getValue();
        assertEquals(savedMessage.getMessageProcessingId(), parentMessage.getMessageProcessingId());
        assertEquals(savedMessage.getS3MessageKey(), parentMessage.getS3MessageKey());
        assertEquals(savedMessage.getContextVariables().size(), 2);
        assertEquals(savedMessage.getContextVariables().get("TestKey1"), "TestValue1");
        assertEquals(savedMessage.getContextVariables().get("TestKey2"), "TestValue2");
        assertEquals(STACK_ENTRY_MP_ID, savedMessage.getParentProcessingId());
    }

    @Test
    public void errorTimeoutTest() {
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        moduleContext.getConfigMap().put(IS_RETRYABLE_BY_DEFAULT, true);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));
        returnSuccess.withContextVariable("TestKey1", "TestValue1");
        returnSuccess.withContextVariable("TestKey2", "TestValue2");
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                        .thenAnswer(inv -> Completable.fromAction(() -> testScheduler.advanceTimeBy(3, TimeUnit.MINUTES))
                                .andThen(Single.fromCallable(() -> returnSuccess)));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .doOnSuccess(val -> {
                    Message message = (Message) val.get(0);
                    EnvironmentManagerMpfErrorPayloadV2 errorPayload = Json.decodeValue(message.getPayload(),
                            EnvironmentManagerMpfErrorPayloadV2.class);
                    assertEquals(MPF_DECIDER_ERROR_MESSAGE_TYPE, message.getMessageType());
                    assertEquals(parentMessage.getMessageType(), errorPayload.getData().getInitiatingMessageType());
                    assertEquals(1, (int) errorPayload.getData().getCurrentRetryCount());
                })
                .test().awaitCount(1)
                .assertNoErrors();
        verify(errorMessageHandlerRx, times(1)).processMessage(any(), any());
        DnpActivityProcessorRxV2Test.assertMessageHandlerTimerCounter(errorMessageHandlerRx.getClass(),
                DnpActivityProcessorRxV2Test.SMALL_SIZE_BUCKET, true, 1, moduleContext);
    }

    @Test
    public void errorPositiveTestUseSameMpId() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        requestMessage.setMessageOptions(new MessageOptions().withUseOriginalMessageProcessingId(true));
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));
        returnSuccess.withContextVariable("TestKey1", "TestValue1");
        returnSuccess.withContextVariable("TestKey2", "TestValue2");

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), ACTIVITY_MESSAGE_SERVICE))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), DECIDER_MESSAGE_SERVICE))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> mpfIntermediateMessage.getMessage().getStack()
                        .get(mpfIntermediateMessage.getMessage().getStack().size() - 1).getMessageProcessingId()
                        .equals(((Message) value.get(0)).getParentProcessingId()))
                .assertValue(value -> {
                    EnvironmentManagerMpfErrorPayloadV2 errorPayload = com.tracelink.dnp.utils.parser.Json
                            .convertValue(mpfIntermediateMessage.getDecodedPayload(), EnvironmentManagerMpfErrorPayloadV2.class).get();
                    return errorPayload.getData().getMessageProcessingId().equals(((Message) value.get(0)).getMessageProcessingId());
                });

        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
        verify(mpfs3Helper, times(1)).getAndDecodeS3File(eq(parentMessage.getS3MessageKey()),
                any(ContextLogger.class));
        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(messageCaptor.capture(),
                eq(parentMessage.getS3MessageKey()));
        Message savedMessage = messageCaptor.getValue();
        assertEquals(savedMessage.getMessageProcessingId(), parentMessage.getMessageProcessingId());
        assertEquals(savedMessage.getS3MessageKey(), parentMessage.getS3MessageKey());
        assertEquals(savedMessage.getContextVariables().size(), 2);
        assertEquals(savedMessage.getContextVariables().get("TestKey1"), "TestValue1");
        assertEquals(savedMessage.getContextVariables().get("TestKey2"), "TestValue2");
    }

    @Test
    public void errorPositiveReprocessedMessageTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.withContextVariable("TestKey1", "TestValue1");
        returnSuccess.withContextVariable("TestKey2", "TestValue2");

        String expectedVersionId = "errorPositiveReprocessedMessageTest-versionId";
        MessageUtils.getLatestMessageStackEntry(message).setS3VersionId(expectedVersionId);

        ArgumentCaptor<SingleMessage<TLObject>> singleMessageCaptor = ArgumentCaptor.forClass(SingleMessage.class);

        Mockito.when(errorMessageHandlerRx.processMessage(any(), singleMessageCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));

        Map<String, String> contextVars = new HashMap<>();
        contextVars.put("errorPositiveReprocessedMessageTest-CVKey", "errorPositiveReprocessedMessageTest-CVVal");
        when(mpfs3Helper.getAndDecodeS3File(eq(parentMessage.getMessageProcessingId()), eq(expectedVersionId), any(ContextLogger.class)))
                .thenReturn(Single.just(parentMessage.clone()
                        .withContextVariables(contextVars)
                        .withS3VersionId(expectedVersionId)));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), ACTIVITY_MESSAGE_SERVICE))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), DECIDER_MESSAGE_SERVICE))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2);

        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
        verify(mpfs3Helper, times(1)).getAndDecodeS3File(eq(parentMessage.getS3MessageKey()),
                any(ContextLogger.class));
        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(messageCaptor.capture(),
                eq(parentMessage.getS3MessageKey()));
        Message savedMessage = messageCaptor.getValue();
        assertEquals(savedMessage.getMessageProcessingId(), parentMessage.getMessageProcessingId());
        assertEquals(savedMessage.getS3MessageKey(), parentMessage.getS3MessageKey());
        assertEquals(savedMessage.getContextVariables().size(), 2);
        assertEquals(savedMessage.getContextVariables().get("TestKey1"), "TestValue1");
        assertEquals(savedMessage.getContextVariables().get("TestKey2"), "TestValue2");
    }

    @Test
    public void errorPositivePresignedUrlTest() {
        String newPresignedUrlValue = "presignedUrl";
        PresignedUrlTestClass presignedUrlPayload =
                MPFBaseUtil.createMockTlObjectWithPresignedUrls(newPresignedUrlValue);
        String encodedPresignedUrlPayload = Json.encode(presignedUrlPayload);
        String mpfS3Payload = com.tracelink.dnp.utils.parser.Json
                .encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location")).get();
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
                anyString(), anyBoolean())).thenReturn(Single.just(encodedPresignedUrlPayload));
        ArgumentCaptor<SingleMessage<TLObject>> singleMessageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        Mockito.when(errorMessageHandlerRx.processMessage(any(), singleMessageCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));
        PowerMockito.when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                        anyString(), any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        int numNestedErrorPayloads = 5;
        mpfIntermediateMessage.getMessage().setPayload(MPFBaseUtil.createMockNestedErrorPayload(numNestedErrorPayloads,
                mpfS3Payload, DECIDER_MESSAGE_TYPE_PRESIGNED_URL));
        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors();

        EnvironmentManagerMpfErrorPayloadV2 capturedErrorPayload =
                (EnvironmentManagerMpfErrorPayloadV2) singleMessageCaptor.getValue().getPayload();
        assertTrue(StringUtils.isNotBlank(capturedErrorPayload.getData().getInitiatingPayload()));
        assertEquals(MPF_DECIDER_ERROR_MESSAGE_TYPE, capturedErrorPayload.getData().getInitiatingMessageType());
        try {
            PresignedUrlTestClass capturedInitiatingPayload = Json.decodeValue(MPFBaseUtil
                            .getNestedInitiatingPayload(numNestedErrorPayloads, Json.encode(capturedErrorPayload)),
                    PresignedUrlTestClass.class);
            assertEquals(newPresignedUrlValue, capturedInitiatingPayload.getDmPresignedURL());
            assertEquals(newPresignedUrlValue, capturedInitiatingPayload.getData().getYourPresignedURL());
            assertEquals(newPresignedUrlValue, capturedInitiatingPayload.getData().getNestedField().getAnotherPresignedUrl());
        } catch (Exception e) {
            fail("Failed to decode and assert on initiatingPayload due to error: " + e.getMessage());
        }
        verify(mpfs3Helper, times(4)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                anyString(), anyBoolean());
    }

    @Test
    public void errorResponseSendRequestTest_legacyMessage() {
        Message legacyMessage = MPFBaseUtil.createMockLegacyMessage(message);
        MPFIntermediateMessageV2 legacyIntermediateMessage = new MPFIntermediateMessageV2(legacyMessage, contextReqs)
                .withContextLogger(logger);
        Message legacyParentMessage = MPFBaseUtil.createMockLegacyMessage(parentMessage);
        Message legacyGrandParentMessage = MPFBaseUtil.createMockLegacyMessage(grandParentMessage);
        when(mpfs3Helper.getAndDecodeS3File(eq(MessageKeyUtils.determineS3MessageKey(legacyMessage)), any(ContextLogger.class)))
                .thenReturn(Single.just(legacyMessage));
        when(mpfs3Helper.getAndDecodeS3File(eq(MessageKeyUtils.determineS3MessageKey(legacyParentMessage)), any(ContextLogger.class)))
                .thenReturn(Single.just(legacyParentMessage));
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class)))
                .thenReturn(Single.just(legacyGrandParentMessage));
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));
        returnSuccess.withContextVariable("TestKey1", "TestValue1");
        returnSuccess.withContextVariable("TestKey2", "TestValue2");

        ArgumentCaptor<SingleMessage<TLObject>> singleMessageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        Map<String, String> originalContextVariables = new HashMap<>(legacyGrandParentMessage.getContextVariables());
        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(legacyIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), ACTIVITY_MESSAGE_SERVICE))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), DECIDER_MESSAGE_SERVICE_ONE))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), DECIDER_MESSAGE_SERVICE))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageType(), DECIDER_MESSAGE_TYPE))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageType(), MPF_DECIDER_ERROR_MESSAGE_TYPE));

        verify(errorMessageHandlerRx, times(1)).processMessage(any(DnpContextRx.class),
                singleMessageCaptor.capture());
        SingleMessage<TLObject> processedMessage = singleMessageCaptor.getValue();
        assertEquals(processedMessage.getContextVariables().size(), originalContextVariables.size());
        assertEquals(processedMessage.getContextVariables(), originalContextVariables);

        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(messageCaptor.capture(), anyString());
        Message savedMessage = messageCaptor.getValue();
        assertEquals(savedMessage.getMessageProcessingId(), parentMessage.getMessageProcessingId());
        assertEquals(savedMessage.getContextVariables().size(), 2);
        assertEquals(savedMessage.getContextVariables().get("TestKey1"), "TestValue1");
        assertEquals(savedMessage.getContextVariables().get("TestKey2"), "TestValue2");
    }

    @Test
    public void errorResponseSendRequestUpdateContextTest() {
        when(eventHeaders.ownerId()).thenReturn(OWNER_ID_2);
        when(eventHeaders.contextualOwner()).thenReturn(OWNER_ID_2);
        when(((CoreHeadersImpl) eventHeaders).getAuthZToken()).thenReturn(AUTHZ_TOKEN_2);

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any())).thenReturn(Single.just(returnSuccess));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContext()
                        .getAuthzToken().equals(AUTHZ_TOKEN_2))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContextualOwner()
                        .equals(OWNER_ID_2))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContext()
                        .getOwnerId().equals(OWNER_ID_2));

        ArgumentCaptor<SingleMessage<TLObject>> singleMessageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        verify(errorMessageHandlerRx, times(1)).processMessage(any(DnpContextRx.class),
                singleMessageCaptor.capture());
        SingleMessage<TLObject> processedMessage = singleMessageCaptor.getValue();
        assertEquals(processedMessage.getContextVariables().size(), 2);

        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(any(Message.class),
                eq(parentMessage.getS3MessageKey()));
    }

    @Test
    public void errorResponseEmptyTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2());

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        mpfIntermediateMessage.getMessage().getStack().remove(0);

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> value.size() == 0);
    }

    @Test
    public void errorResponseNonEmptyContextVariablesTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2());
        returnSuccess.withContextVariable("Key", "Value");

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> "app-name:decider-service:v1".equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                        .getMessageType()))
                .assertValue(val -> MPFIllegalArgumentException.class.getCanonicalName()
                        .equals(((Message) val.get(0)).getMessageError().getExceptionClass()));
    }

    @Test
    public void timerMessageCreateSuccessTest1() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();

        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        requestMessage.setPayload(messagePayload);
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        TLTimerMessageV2 timerMessage = new TLTimerMessageV2();
        timerMessage.setTimerName("TimerCreateTest");
        timerMessage.setMsUntilExecute(2000);
        timerMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        timerMessage.setPayload(new MessagePayload());
        List<TLTimerMessageV2> timerList = new ArrayList<>();
        timerList.add(timerMessage);

        returnSuccess.setTimerList(timerList);

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        String parentMessageProcessingId = mpfIntermediateMessage.getMessage()
                .getStack()
                .get(mpfIntermediateMessage.getMessage().getStack().size() - 1).getMessageProcessingId();

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> (value.size() == 2))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getPayload(), "hello apt"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(1)).getMessageType(),
                        MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(value -> parentMessageProcessingId.equals(((Message) value.get(0)).getParentProcessingId()))
                .assertValue(value -> parentMessageProcessingId.equals(((Message) value.get(1)).getParentProcessingId()))
                .assertValue(value -> ((Message) value.get(1)).getPayload().contains(parentMessageProcessingId));
    }

    @Test
    public void errorTranslatePositiveTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        requestMessage.setPayload(messagePayload);
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getPayload(), "hello apt"));
    }

    @Test
    public void noDecisionMessageWithoutStackTest() {
        var configMap = moduleContext.getConfigMap();
        configMap.put(IS_RETRYABLE_BY_DEFAULT, true);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        message.setStack(Collections.emptyList());

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void noDecisionMessageWithStackTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void transientExceptionUpdateParentTest() {
        MessageChildListEntry originalChildListEntry = parentMessage.getS3Details().getChildList().get(0);
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new RetryableException("Expected")));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        Mockito.verify(errorMessageHandlerRx, times(4))
                .processMessage(any(), any());
        Message savedMessage = messageCaptor.getValue();
        assertEquals(1, savedMessage.getS3Details().getHistory().size());
        assertEquals(0, savedMessage.getS3Details().getChildList().size());
        assertEquals(originalChildListEntry.getMessageService(),
                savedMessage.getS3Details().getHistory().get(0).getMessageService());
        assertEquals(originalChildListEntry.getMessageType(),
                savedMessage.getS3Details().getHistory().get(0).getMessageType());
        MessageErrorDetails details = savedMessage.getS3Details().getHistory().get(0).getResponse()
                .getErrorDetails();
        assertEquals(ERROR_MSG, details.getErrorMessage());
        assertEquals(ERROR_CODE, details.getErrorCode());
        assertEquals(EXCEPTION_CLASS, details.getExceptionClass());
        assertEquals(ERROR_LOCALIZATION_KEY, details.getErrorLocalizationKey());
        Mockito.verify(mpfs3Helper, times(4)).saveMPFMessageToS3(any(Message.class), anyString());
        Mockito.verify(mpfs3Helper, times(0)).getAndDecodeS3File(anyString(), anyString(), any(ContextLogger.class));
        Mockito.verify(mpfs3Helper, times(5)).getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class));
        Mockito.verify(mpfs3Helper, times(4)).getAndDecodeS3File(anyString(), any(ContextLogger.class));
    }

    @Test
    public void errorReadingOriginalMessageTest() {
        String expectedRequestVersionId = "errorReadingOriginalMessageTest-requestVersionId";
        MessageUtils.getLatestMessageStackEntry(message).setS3VersionId(expectedRequestVersionId);
        RuntimeException expectedError = new RuntimeException();
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), eq(false), any(ContextLogger.class)))
                .thenReturn(Single.error(expectedError));
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), eq(true), any(ContextLogger.class)))
                .thenReturn(Single.just(parentMessage));

        when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new RetryableException("Expected")));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(expectedError);
        verify(errorMessageHandlerRx, times(0))
                .processMessage(any(), any());
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        Mockito.verify(mpfs3Helper, times(5)).getAndDecodeS3File(any(MessageStackEntry.class), eq(false),
                any(ContextLogger.class));
        Mockito.verify(mpfs3Helper, times(5)).getAndDecodeS3File(any(MessageStackEntry.class), eq(true),
                any(ContextLogger.class));
    }

    @Test
    public void errorReadingLatestMessageTest() {
        RuntimeException expectedError = new RuntimeException();
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class)))
                .thenReturn(Single.error(expectedError));

        when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new RetryableException("Expected")));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(expectedError);
        verify(errorMessageHandlerRx, times(0))
                .processMessage(any(), any());
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfs3Helper, times(5)).getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(),
                any(ContextLogger.class));
    }

    @Test
    public void errorReadingLatestMessageSameErrorPropagatedTest() {
        RetryableException expectedError = new RetryableException("Expected");
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class)))
                .thenReturn(Single.error(expectedError));

        when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(expectedError));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(expectedError);
        verify(errorMessageHandlerRx, times(0))
                .processMessage(any(), any());
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfs3Helper, times(5)).getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(),
                any(ContextLogger.class));
    }

    @Test
    public void errorReadingLatestMessage_differentRetryableErrorReturnsPostProcessingExceptionTest() {
        RetryableException originalError = new RetryableException("Original");
        RetryableException s3Error = new RetryableException("S3");

        AtomicInteger counter = new AtomicInteger(0);
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), eq(true), any(ContextLogger.class)))
                .thenAnswer(invocation -> {
                    if (counter.incrementAndGet() == 5) {
                        return Single.error(originalError);
                    }
                    return Single.error(s3Error);
                });

        when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(originalError));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(throwable -> throwable instanceof MPFPostProcessingException
                        && throwable.getCause().equals(originalError)
                        && throwable.getMessage().equals(
                        ENCOUNTERED_ERROR_DURING_ERROR_HANDLING + s3Error.getMessage()));
        verify(errorMessageHandlerRx, times(0))
                .processMessage(any(), any());
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfs3Helper, times(5)).getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(),
                any(ContextLogger.class));
    }

    @Test
    public void messageInErrorNoStackTest() {
        var configMap = moduleContext.getConfigMap();
        configMap.put(IS_RETRYABLE_BY_DEFAULT, true);
        message.setStack(Collections.emptyList());
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new RetryableException("Expected")));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage, mpfs3Helper).test().awaitCount(1)
                .assertNoErrors();
        Mockito.verify(errorMessageHandlerRx, times(0))
                .processMessage(any(), any());
        Mockito.verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

        @Test
        public void messageInErrorParentNoStackTest () {
            parentMessage.setStack(Collections.emptyList());
            when(mpfs3Helper.getAndDecodeS3File(anyString(), anyString(),
                    any(ContextLogger.class))).thenReturn(Single.just(parentMessage));

            Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new RetryableException("Expected")));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage, mpfs3Helper).test().awaitCount(1)
                .assertNoErrors();
        Mockito.verify(errorMessageHandlerRx, times(4))
                .processMessage(any(), any());
        Mockito.verify(mpfs3Helper, times(4)).saveMPFMessageToS3(any(Message.class), anyString());
        Mockito.verify(mpfs3Helper, never()).getAndDecodeS3File(anyString(), anyString(), any(ContextLogger.class));
        Mockito.verify(mpfs3Helper, times(5)).getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(),
                any(ContextLogger.class));
        Mockito.verify(mpfs3Helper, times(4)).getAndDecodeS3File(anyString(), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
    }

        @Test
        public void parentNoChildListTest () {
            parentMessage.getS3Details().setChildList(Collections.emptyList());

            Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new RetryableException("Expected")));

            dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage, mpfs3Helper).test().awaitCount(1).assertNoErrors()
                    .assertValue(val -> "app-name:decider-service:v1".equals(((Message) val.get(0)).getMessageService()))
                    .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                            .getMessageType()));

            Mockito.verify(errorMessageHandlerRx, times(4))
                    .processMessage(any(), any());
            Mockito.verify(mpfs3Helper, times(4)).saveMPFMessageToS3(any(Message.class), anyString());
            Mockito.verify(mpfs3Helper, times(5)).getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(),
                    any(ContextLogger.class));
            Mockito.verify(mpfs3Helper, times(4)).getAndDecodeS3File(anyString(), any(ContextLogger.class));
        }

        @Test
        public void errorS3WriteTest () {
            when(mpfs3Helper.saveMPFMessageToS3(messageCaptor.capture(), anyString()))
                    .thenReturn(Single.error(new RuntimeException()));

            Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new RetryableException("Expected")));

            dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage, mpfs3Helper).test().awaitCount(1).assertNoErrors()
                    .assertValue(val -> DECIDER_MESSAGE_SERVICE.equals(((Message) val.get(0)).getMessageService()))
                    .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                            .getMessageType()));

            Mockito.verify(errorMessageHandlerRx, times(4))
                    .processMessage(any(), any());
            Mockito.verify(mpfs3Helper, times(4)).saveMPFMessageToS3(any(Message.class), anyString());
            Mockito.verify(mpfs3Helper, times(5)).getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class));
            Mockito.verify(mpfs3Helper, times(4)).getAndDecodeS3File(anyString(), any(ContextLogger.class));
        }


        @Test
        public void errorInvalidPresignedUrlFailureTest () {
            PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("invalidPresignedUrl");
            TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                    .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                    .withRequest(new TLRequestMessageV2()
                            .withMessageType(ACTIVITY_MESSAGE_TYPE)
                            .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                            .withPayload(originalPayload))
                    .withFact(new TLFactMessageV2()
                            .withMessageType(FACT_MESSAGE_TYPE)
                            .withPayload(originalPayload));

            when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.just(returnSuccess));

            PowerMockito.when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                            anyString(), any(Message.class), any(ContextLogger.class)))
                    .thenReturn(Completable.error(new MPFBadRequestException("Failed to copy presigned url field")));

            dnpDeciderErrorMessageProcessorRxV2
                    .processMessage(mpfIntermediateMessage, mpfs3Helper)
                    .test().awaitCount(1)
                    .assertError(BadRequestException.class)
                    .assertErrorMessage("Failed to copy presigned url field");

            verify(mpfs3Helper, times(2)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                    anyString(), any(Message.class), any(ContextLogger.class));
            verify(errorMessageHandlerRx, times(1)).processMessage(any(), any());
        }

    @Test
    public void errorRetryablePresignedUrlFailureTest () {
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

        when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        PowerMockito.when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                        anyString(), any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.error(new RetryableException("Failed to copy presigned url field")));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(RetryableException.class)
                .assertErrorMessage("Failed to copy presigned url field");

        // 1 initial, 3 in-pod retry, 1 for retry timer (not retried itself)
        verify(mpfs3Helper, times(5)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        verify(errorMessageHandlerRx, times(4)).processMessage(any(), any());
    }

        @Test
        public void transientExceptionFailureTest () {
            Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new RetryableException("TRANSIENT_ERROR_MESSAGE")));

            dnpDeciderErrorMessageProcessorRxV2
                    .processMessage(mpfIntermediateMessage, mpfs3Helper)
                    .test()
                    .awaitCount(1)
                    .assertNoErrors()
                    .assertValue(val -> DECIDER_MESSAGE_SERVICE.equals(((Message) val.get(0)).getMessageService()))
                    .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                            .getMessageType()))
                    .assertValue(val -> ((Message) val.get(0)).getMessageError().isRetryableError())
                    .assertValue(val -> {
                        EnvironmentManagerMpfErrorPayloadV2 payload = Json.decodeValue(((Message) val.get(0)).getPayload(),
                                EnvironmentManagerMpfErrorPayloadV2.class);
                        EnvironmentManagerMpfErrorPayloadV2 initiatingPayload = Json.decodeValue(payload.getData().getInitiatingPayload(),
                                EnvironmentManagerMpfErrorPayloadV2.class);
                        return RetryableException.class.getCanonicalName().equals(payload.getData().getExceptionClass())
                                && payload.getData().getErrorMessage().equals("TRANSIENT_ERROR_MESSAGE")
                                && initiatingPayload.getData().getMessageProcessingId().equals(message.getMessageProcessingId());
                    });

            Mockito.verify(errorMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                    .processMessage(any(), any());
            assertEquals(3, mpfIntermediateMessage.getMessage().getContext().getHeaders().getStack().size());
            String expectedEntry = "local|application-manager|ammodule|environment-manager:mpf-decider-error-message|app-name:decider-service:v1";
            assertEquals(expectedEntry, mpfIntermediateMessage.getMessage().getContext().getHeaders().getStack().get("2"));
            assertEquals(1, mpfIntermediateMessage.getMessage().getContext().getHeaders().getStack().values().stream()
                    .filter(expectedEntry::equals).count());
        }

        @Test
        public void transientExceptionFailurePresignedUrlTest () {
            String mpfS3Payload = com.tracelink.dnp.utils.parser.Json
                    .encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location")).get();
            List<String> mockPresignedUrlPayloads =
                    MPFBaseUtil.createMockTlObjectsWithPresignedUrls(EnvironmentUtils.getMessageRetries() + 1)
                            .stream().map(Json::encode).collect(Collectors.toList());
            PowerMockito.when(mpfs3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                            anyString(), anyBoolean()))
                    .thenReturn(Single.just(mockPresignedUrlPayloads.get(0)))
                    .thenReturn(Single.just(mockPresignedUrlPayloads.get(1)))
                    .thenReturn(Single.just(mockPresignedUrlPayloads.get(2)))
                    .thenReturn(Single.just(mockPresignedUrlPayloads.get(3)));
            ArgumentCaptor<SingleMessage<TLObject>> singleMessageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
            int numNestedErrorPayloads = 1;
            String errorPayload = MPFBaseUtil.createMockNestedErrorPayload(numNestedErrorPayloads,
                    mpfS3Payload, DECIDER_MESSAGE_TYPE_PRESIGNED_URL);
            mpfIntermediateMessage.getMessage().setPayload(errorPayload);
            when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new RetryableException("TRANSIENT_ERROR_MESSAGE")));

            dnpDeciderErrorMessageProcessorRxV2
                    .processMessage(mpfIntermediateMessage, mpfs3Helper)
                    .test()
                    .awaitCount(1)
                    .assertNoErrors()
                    .assertValue(val -> DECIDER_MESSAGE_SERVICE.equals(((Message) val.get(0)).getMessageService()))
                    .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                            .getMessageType()))
                    .assertValue(val -> ((Message) val.get(0)).getMessageError().isRetryableError());

            verify(errorMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                    .processMessage(any(), singleMessageCaptor.capture());
            verify(mpfs3Helper, times(EnvironmentUtils.getMessageRetries() + 1))
                    .generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(), anyString(), anyBoolean());
            verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                    anyString(), any(Message.class), any(ContextLogger.class));

        }

        @Test
        public void permanentExceptionFailureTest () {
            Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new MPFBadRequestException("PERMANENT_ERROR_MESSAGE", new HashMap<>())));

            dnpDeciderErrorMessageProcessorRxV2
                    .processMessage(mpfIntermediateMessage, mpfs3Helper)
                    .test()
                    .awaitCount(1)
                    .assertNoErrors()
                    .assertValue(val -> DECIDER_MESSAGE_SERVICE.equals(((Message) val.get(0)).getMessageService()))
                    .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                            .getMessageType()))
                    .assertValue(val -> {
                        EnvironmentManagerMpfErrorPayloadV2 payload = Json.decodeValue(((Message) val.get(0)).getPayload(),
                                EnvironmentManagerMpfErrorPayloadV2.class);
                        return "PERMANENT_ERROR_MESSAGE".equals(payload.getData().getErrorMessage())
                                && MPFBadRequestException.class.getCanonicalName().equals(payload.getData()
                                .getExceptionClass());
                    });

            Mockito.verify(errorMessageHandlerRx, times(1))
                    .processMessage(any(), any());
        }

        @Test
        public void invalidResponseMessageFailureTest () {
            Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.just(new TLDeciderReturnV2()
                            .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE)
                            .withRequest(new TLRequestMessageV2().withPayload(new MessagePayload()))));

            dnpDeciderErrorMessageProcessorRxV2
                    .processMessage(mpfIntermediateMessage, mpfs3Helper)
                    .test()
                    .awaitCount(1)
                    .assertNoErrors()
                    .assertValue(val -> DECIDER_MESSAGE_SERVICE.equals(((Message) val.get(0)).getMessageService()))
                    .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                            .getMessageType()))
                    .assertValue(val -> {
                        EnvironmentManagerMpfErrorPayloadV2 payload = Json.decodeValue(((Message) val.get(0)).getPayload(),
                                EnvironmentManagerMpfErrorPayloadV2.class);
                        return "messageType on outgoing response is empty".equals(payload.getData().getErrorMessage())
                                && MPFIllegalArgumentException.class.getCanonicalName().equals(payload.getData()
                                .getExceptionClass());
                    });

            Mockito.verify(errorMessageHandlerRx)
                    .processMessage(any(), any());
        }

        @Test
        public void handlerThrowExceptionFailureTest () {
            Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenThrow(new IllegalStateException("Illegal State"));

            dnpDeciderErrorMessageProcessorRxV2
                    .processMessage(mpfIntermediateMessage, mpfs3Helper)
                    .test()
                    .awaitCount(1)
                    .assertNoErrors()
                    .assertValue(val -> DECIDER_MESSAGE_SERVICE.equals(((Message) val.get(0)).getMessageService()))
                    .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                            .getMessageType()))
                    .assertValue(val -> {
                        EnvironmentManagerMpfErrorPayloadV2 payload = Json.decodeValue(((Message) val.get(0)).getPayload(),
                                EnvironmentManagerMpfErrorPayloadV2.class);
                        return "Illegal State".equals(payload.getData().getErrorMessage())
                                && IllegalStateException.class.getCanonicalName().equals(payload.getData()
                                .getExceptionClass());
                    });

            Mockito.verify(errorMessageHandlerRx, times(4))
                    .processMessage(any(), any());
        }

    @Test
    public void errorInheritDefaultFallThroughTest() throws Exception {
        mpfIntermediateMessage.getMessage().getRetrialConfiguration().setParkBackOffInSeconds(50000L);
        TLDefaultMpfErrorHandler tlDefaultMpfErrorHandler = spy(new TLDefaultMpfErrorHandler(CUSTOM_TIMER_NAME,
                DEFAULT_MAX_BACKOFF_IN_SECONDS));
        whenNew(TLDefaultMpfErrorHandler.class).withArguments(eq(CUSTOM_TIMER_NAME), anyLong())
                .thenReturn(tlDefaultMpfErrorHandler);

        customDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(tlDefaultMpfErrorHandler, times(4)).processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verifyNew(TLDefaultMpfErrorHandler.class, times(4)).withArguments(anyString(), eq(DEFAULT_MAX_BACKOFF_IN_SECONDS));
        verify(customErrorDecider, times(4)).createTimerName(any(SingleMessage.class));
        verify(customErrorDecider, times(4)).calculateWaitIntervalSecs(any(SingleMessage.class), anyInt(), anyLong());
        verify(customErrorDecider, times(4)).preProcessErrorMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(customErrorDecider, times(4)).processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(logger, times(8)).error(anyString(), any(Exception.class));
    }

    @Test
    public void errorMaxRetryFallThroughTest() throws Exception {
        mpfIntermediateMessage.getMessage().setPayload(com.tracelink.dnp.utils.parser.Json.encode(new EnvironmentManagerMpfErrorPayloadV2()
                .withData(new Data()
                        .withMessageProcessingStartedTime(Instant.now().getEpochSecond())
                        .withMessageProcessingId(message.getMessageProcessingId())
                        .withInitiatingMessageType(DECIDER_MESSAGE_TYPE)
                        .withCurrentRetryCount(6)
                        .withInitiatingPayload(com.tracelink.dnp.utils.parser.Json.encode(new MessagePayload().withId("id")).get()))).get());
        TLDefaultMpfErrorHandler tlDefaultMpfErrorHandler = spy(new TLDefaultMpfErrorHandler(CUSTOM_TIMER_NAME,
                new Long(150)));
        whenNew(TLDefaultMpfErrorHandler.class).withArguments(eq(CUSTOM_TIMER_NAME), anyLong())
                .thenReturn(tlDefaultMpfErrorHandler);

        customDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(tlDefaultMpfErrorHandler, times(4)).processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verifyNew(TLDefaultMpfErrorHandler.class, times(4)).withArguments(anyString(), eq(new Long(4800)));
        verify(customErrorDecider, times(4)).createTimerName(any(SingleMessage.class));
        verify(customErrorDecider, times(4)).calculateWaitIntervalSecs(any(SingleMessage.class), anyInt(), anyLong());
        verify(customErrorDecider, times(4)).preProcessErrorMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(customErrorDecider, times(4)).processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(logger, times(8)).error(anyString(), any(Exception.class));
    }

    @Test
    public void errorNegativeRetryFallThroughTest() throws Exception {
        mpfIntermediateMessage.getMessage().setPayload(com.tracelink.dnp.utils.parser.Json.encode(new EnvironmentManagerMpfErrorPayloadV2()
                .withData(new Data()
                        .withMessageProcessingStartedTime(Instant.now().getEpochSecond())
                        .withMessageProcessingId(message.getMessageProcessingId())
                        .withInitiatingMessageType(DECIDER_MESSAGE_TYPE)
                        .withCurrentRetryCount(-1)
                        .withInitiatingPayload(com.tracelink.dnp.utils.parser.Json.encode(new MessagePayload().withId("id")).get()))).get());
        TLDefaultMpfErrorHandler tlDefaultMpfErrorHandler = spy(new TLDefaultMpfErrorHandler(CUSTOM_TIMER_NAME,
                new Long(150)));
        whenNew(TLDefaultMpfErrorHandler.class).withArguments(eq(CUSTOM_TIMER_NAME), anyLong())
                .thenReturn(tlDefaultMpfErrorHandler);

        customDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(tlDefaultMpfErrorHandler, times(4)).processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verifyNew(TLDefaultMpfErrorHandler.class, times(4)).withArguments(anyString(), eq(new Long(150)));
        verify(customErrorDecider, times(4)).createTimerName(any(SingleMessage.class));
        verify(customErrorDecider, times(4)).calculateWaitIntervalSecs(any(SingleMessage.class), anyInt(), anyLong());
        verify(customErrorDecider, times(4)).preProcessErrorMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(customErrorDecider, times(4)).processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(logger, times(8)).error(anyString(), any(Exception.class));
    }

    @Test
    public void errorLinearBackoffFallThroughTest() throws Exception {
        when(configurationClient.getValue(anyString(), anyBoolean(), any(Class.class))).thenReturn(true);
        TLDefaultMpfErrorHandler tlDefaultMpfErrorHandler = spy(new TLDefaultMpfErrorHandler(CUSTOM_TIMER_NAME,
                CUSTOM_WAIT_INTERVAL));
        whenNew(TLDefaultMpfErrorHandler.class).withArguments(eq(CUSTOM_TIMER_NAME), anyLong())
                .thenReturn(tlDefaultMpfErrorHandler);

        customDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(tlDefaultMpfErrorHandler, times(4)).processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(customErrorDecider, times(4)).createTimerName(any(SingleMessage.class));
        verify(customErrorDecider, never()).calculateWaitIntervalSecs(any(SingleMessage.class), anyInt(), anyLong());
        verify(customErrorDecider, times(4)).preProcessErrorMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(customErrorDecider, times(4)).processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(logger, times(8)).error(anyString(), any(Exception.class));
    }

    @Test
    public void errorInheritDefaultHandlingTest() throws Exception {
        TLDefaultMpfErrorHandler tlDefaultMpfErrorHandler = spy(new TLDefaultMpfErrorHandler(CUSTOM_TIMER_NAME,
                CUSTOM_WAIT_INTERVAL));
        doReturn(Single.just(new TLDeciderReturnV2())).when(tlDefaultMpfErrorHandler)
                .processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        whenNew(TLDefaultMpfErrorHandler.class).withArguments(eq(CUSTOM_TIMER_NAME), eq(CUSTOM_WAIT_INTERVAL))
                .thenReturn(tlDefaultMpfErrorHandler);

        customDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(tlDefaultMpfErrorHandler).processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(customErrorDecider).createTimerName(any(SingleMessage.class));
        verify(customErrorDecider).calculateWaitIntervalSecs(any(SingleMessage.class), anyInt(), anyLong());
        verify(customErrorDecider).preProcessErrorMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(customErrorDecider, never()).processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(logger, never()).error(anyString(), any(Exception.class));
    }

    @Test
    public void errorInPreprocessTest() throws Exception {
        TLDefaultMpfErrorHandler tlDefaultMpfErrorHandler = spy(new TLDefaultMpfErrorHandler(CUSTOM_TIMER_NAME,
                CUSTOM_WAIT_INTERVAL));
        whenNew(TLDefaultMpfErrorHandler.class).withArguments(eq(CUSTOM_TIMER_NAME), eq(CUSTOM_WAIT_INTERVAL))
                .thenReturn(tlDefaultMpfErrorHandler);
        when(customErrorDecider.useDefaultRetry(any(DnpContextRx.class), any(SingleMessage.class))).thenReturn(false);
        when(customErrorDecider.preProcessErrorMessage(any(DnpContextRx.class), any(SingleMessage.class)))
                .thenReturn(Completable.error(new Exception()));

        customDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(tlDefaultMpfErrorHandler, never()).processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(customErrorDecider, never()).createTimerName(any(SingleMessage.class));
        verify(customErrorDecider, never()).calculateWaitIntervalSecs(any(SingleMessage.class), anyInt(), anyLong());
        verify(customErrorDecider, times(4)).preProcessErrorMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(customErrorDecider, times(4)).processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(logger, times(8)).error(anyString(), any(Exception.class));
    }

    @Test
    public void errorTopOfStackTest() throws Exception {
        TLDefaultMpfErrorHandler tlDefaultMpfErrorHandler = spy(new TLDefaultMpfErrorHandler(CUSTOM_TIMER_NAME,
                CUSTOM_WAIT_INTERVAL));
        whenNew(TLDefaultMpfErrorHandler.class).withArguments(eq(CUSTOM_TIMER_NAME), eq(CUSTOM_WAIT_INTERVAL))
                .thenReturn(tlDefaultMpfErrorHandler);
        doReturn(Single.error(new MPFException("Error"))).when(customErrorDecider)
                .processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        mpfIntermediateMessage.getMessage()
                .withStack(Collections.singletonList(mpfIntermediateMessage.getMessage().getStack().get(0)));

        customDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(tlDefaultMpfErrorHandler, times(4)).processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(customErrorDecider, times(4)).createTimerName(any(SingleMessage.class));
        verify(customErrorDecider, times(4)).calculateWaitIntervalSecs(any(SingleMessage.class), anyInt(), anyLong());
        verify(customErrorDecider, times(4)).preProcessErrorMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(customErrorDecider, times(4)).processMessage(any(DnpContextRx.class), any(SingleMessage.class));
        verify(logger, times(12)).error(anyString(), any(Exception.class));
    }

        @TLMPFDeciderErrorHandler(
                messageService = "app:test-msg-srv"
        )
        public static class ErrorDecider implements TLErrorMessageHandlerRxV2<SingleMessage<TLObject>> {

            @Override
            public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx, SingleMessage<TLObject> payload) {
                return null;
            }
        }

        @TLMPFDeciderErrorHandler(
                messageService = "app-name:notification-service:v1"
        )
        public static class HandlerPayloadNotification implements TLErrorMessageHandlerRxV2<SingleMessage<MessagePayload>> {

            @Override
            public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                            SingleMessage<MessagePayload> payload) {
                MessagePayload payload1 = payload.getPayload();
                return Single.just(new TLDeciderReturnV2());
            }
        }

    @TLMPFDeciderErrorHandler(
            messageService = "app:test-msg-srv-custom"
    )
    public class CustomErrorDecider implements TLErrorMessageHandlerRxV2<SingleMessage<TLObject>> {

        @Override
        public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx, SingleMessage<TLObject> payload) {
            return Single.just(new TLDeciderReturnV2());
        }

        @Override
        public boolean useDefaultRetry(DnpContextRx dnpContextRx, SingleMessage<TLObject> errorMessage) {
            return true;
        }

        @Override
        public String createTimerName(SingleMessage<TLObject> errorMessage) {
            return CUSTOM_TIMER_NAME;
        }

        @Override
        public long calculateWaitIntervalSecs(SingleMessage<TLObject> errorMessage, int currentRetryCount, long parkBackOffInSeconds) {
            currentRetryCount = currentRetryCount > 0 ? currentRetryCount : 1;
            return Math.round(Math.pow(2, currentRetryCount-1) * parkBackOffInSeconds);
        }
    }
}
