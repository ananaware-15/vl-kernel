/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMPFDeciderErrorHandler;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFRetryableException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.Data;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.appregister.HandlerStyle;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageErrorDetails;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MessagePayload;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.utils.exceptions.DecodeException;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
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
import org.testcontainers.shaded.org.apache.commons.lang.StringUtils;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.AUTHZ_TOKEN_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE_ONE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE_PRESIGNED_URL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.VERSION_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockGetObjectResponse;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V3_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@RunWith(PowerMockRunner.class)
@PrepareForTest({
        JsonSchemaManager.class, MPFS3Helper.class, DnpBaseMessageProcessorV2.class
})
public class DnpErrorProcessorRxV2Test extends MPFTestBaseHelper {
    public static final String ERROR_MSG = "ErrorMsg";
    public static final String ERROR_CODE = "500";
    public static final String EXCEPTION_CLASS = "java.io.IOException";
    public static final String ERROR_LOCALIZATION_KEY = "en";
    private volatile TLErrorMessageHandlerRxV2<SingleMessage<TLObject>> errorMessageHandlerRx;
    private volatile DnpDeciderErrorMessageProcessorRxV2 dnpDeciderErrorMessageProcessorRxV2;
    private volatile TLErrorMessageHandlerRxV2<SingleMessage<TestHandlerPayload>> handlerPayloadMessageHandlerRx;
    private volatile DnpDeciderErrorMessageProcessorRxV2 handlerPayloadMessageProcessorRx;
    private EventHeaders eventHeaders;
    private Message message;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private Message parentMessage;
    private Message grandParentMessage;
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";
    private static MPFS3Helper mpfs3Helper;
    private ArgumentCaptor<Message> messageCaptor;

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
        ClassLoader classLoader = mock(ClassLoader.class);
        Class clazz = EnvironmentManagerMpfErrorPayloadV1.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();
        init();
    }

    public void init() {
        super.init();
        errorMessageHandlerRx = mock(ErrorDecider.class);
        DnpContextRx context = mock(DnpContextRx.class);
        ContextLogger logger = mock(ContextLogger.class);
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
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);
        Mockito.when(messageHeaders.messageType()).thenReturn(message.getMessageType());
        parentMessage = MPFBaseUtil.createMockParentDeciderResponseMessage(logger, message);
        parentMessage.setMessageError(new MessageError().withErrorMessage(ERROR_MSG).withErrorCode(ERROR_CODE)
                .withExceptionClass(EXCEPTION_CLASS).withErrorLocalizationKey(ERROR_LOCALIZATION_KEY));
        parentMessage.setPayload(Json.encode(new EnvironmentManagerMpfErrorPayloadV1()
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
            Assert.fail("MPFS3Helper initialization failed: " + Arrays.toString(e.getStackTrace()));
        }

        messageCaptor = ArgumentCaptor.forClass(Message.class);
        when(mpfs3Helper.saveMPFMessageToS3(messageCaptor.capture(), anyString(), any(MPFS3Client.class)))
                .thenReturn(Single.just(message.getS3MessageKey()));

        when(mpfs3Helper.getMPFMessageFromS3(eq(parentMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), nullable(String.class), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(parentMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(eq(parentMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(createMockGetObjectResponse(Json.encode(parentMessage), VERSION_ID)));
        when(mpfs3Helper.getMPFMessageFromS3(eq(parentMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentMessage)));

        when(mpfs3Helper.getMPFMessageFromS3(eq(message.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), nullable(String.class), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(message)));
        when(mpfs3Helper.getMPFMessageFromS3(eq(message.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(createMockGetObjectResponse(Json.encode(message), VERSION_ID)));
        when(mpfs3Helper.getMPFMessageFromS3(eq(message.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(message)));

        when(mpfs3Helper.getMPFMessageFromS3(eq(grandParentMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), nullable(String.class), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(grandParentMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(eq(grandParentMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(createMockGetObjectResponse(Json.encode(grandParentMessage), VERSION_ID)));
        when(mpfs3Helper.getMPFMessageFromS3(eq(grandParentMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(grandParentMessage)));

        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), any(HeadersInternalRequestHeaderV2.class),
                anyBoolean(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenCallRealMethod();
        when(mpfs3Helper.getAndDecodeS3File(anyString(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenCallRealMethod();
        when(mpfs3Helper.getAndDecodeS3File(anyString(), anyLong(), anyString(), anyString(), anyString(),
                any(MPFS3Client.class), any(ContextLogger.class))).thenCallRealMethod();

        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(), any(Message.class), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        Mockito.when(mpfs3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                        anyString(), any(MPFS3Client.class)))
                .thenAnswer(invocation -> Single.just(io.vertx.core.json.Json.encode(invocation.getArgument(1))));

        Vertx vertx = mock(Vertx.class);
        JsonObject moduleConfig = mock(JsonObject.class);
        MessageHandler messageHandler = new MessageHandler();
        messageHandler.setHandlerType("error");
        messageHandler.setMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE);
        messageHandler.setMessageService(DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE);
        messageHandler.setHandlerStyle(HandlerStyle.RX);
        messageHandler.setHandlerVersion(2);
        messageHandler.setDisableTranslation(false);
        TLMessagePipelineManager pipelineManager = mock(TLMessagePipelineManager.class);
        PowerMockito.when(pipelineManager.getModuleContext()).thenReturn(moduleContext);
        PowerMockito.when(pipelineManager.getContextLogger()).thenReturn(logger);
        DnpMessageProcessorV2Builder messageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(errorMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(errorMessageHandlerRx))
                        .withPipelineManager(pipelineManager);
        dnpDeciderErrorMessageProcessorRxV2 = new DnpDeciderErrorMessageProcessorRxV2(messageProcessorBuilder);
        dnpDeciderErrorMessageProcessorRxV2 = spy(dnpDeciderErrorMessageProcessorRxV2);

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
        handlerPayloadMessageProcessorRx = new DnpDeciderErrorMessageProcessorRxV2(
                messageProcessorBuilderHandlerPayload);
        handlerPayloadMessageProcessorRx = spy(handlerPayloadMessageProcessorRx);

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

    }

    @Test
    public void handlerPayloadDecodeTest() {
        handlerPayloadMessageProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();

        ArgumentCaptor<SingleMessage<TestHandlerPayload>> messageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        verify(handlerPayloadMessageHandlerRx, times(1)).processMessage(any(DnpContextRx.class),
                messageCaptor.capture());
        SingleMessage<TestHandlerPayload> messageToProcess = messageCaptor.getValue();
        assertEquals(messageToProcess.getPayload().getClass(), TestHandlerPayload.class);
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
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();

        ArgumentCaptor<SingleMessage<TLObject>> messageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        verify(errorMessageHandlerRx, times(1)).processMessage(any(DnpContextRx.class),
                messageCaptor.capture());
        SingleMessage<TLObject> messageToProcess = messageCaptor.getValue();
        assertEquals(messageToProcess.getPayload().getClass(), EnvironmentManagerMpfErrorPayloadV1.class);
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
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), ACTIVITY_MESSAGE_SERVICE))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), DECIDER_MESSAGE_SERVICE))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2);

        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
        verify(mpfs3Helper, times(1)).getMPFMessageFromS3(
                ArgumentMatchers.same(parentMessage.getMessageProcessingId()), anyString(), anyString(), anyLong(),
                any(MPFS3Client.class));
        verify(mpfs3Helper, times(0)).getMPFMessageFromS3(
                ArgumentMatchers.same(parentMessage.getMessageProcessingId()), anyString(), anyString(), anyLong(),
                anyString(), any(MPFS3Client.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).getMPFMessageFromS3(eq(parentMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(messageCaptor.capture(),
                eq(parentMessage.getS3MessageKey()), any(MPFS3Client.class));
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
        when(mpfs3Helper.getMPFMessageFromS3(eq(parentMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), eq(expectedVersionId), any(MPFS3Client.class),
                any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentMessage.clone()
                        .withContextVariables(contextVars)
                        .withS3VersionId(expectedVersionId))));
        when(mpfs3Helper.getMPFMessageFromS3(eq(parentMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(createMockGetObjectResponse(
                        Json.encode(parentMessage.withContextVariables(null)), VERSION_ID)));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), ACTIVITY_MESSAGE_SERVICE))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), DECIDER_MESSAGE_SERVICE))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2);

        assertEquals(singleMessageCaptor.getValue().getContextVariables(), contextVars);

        ArgumentCaptor<Message> messageCaptor = ArgumentCaptor.forClass(Message.class);
        verify(mpfs3Helper, times(1)).getMPFMessageFromS3(
                ArgumentMatchers.same(parentMessage.getMessageProcessingId()), anyString(), anyString(), anyLong(),
                any(MPFS3Client.class));
        verify(mpfs3Helper, times(1)).getMPFMessageFromS3(
                ArgumentMatchers.same(parentMessage.getMessageProcessingId()), anyString(), anyString(), anyLong(),
                anyString(), any(MPFS3Client.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).getMPFMessageFromS3(eq(parentMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(messageCaptor.capture(),
                eq(parentMessage.getS3MessageKey()), any(MPFS3Client.class));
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
                anyString(), any(MPFS3Client.class))).thenReturn(Single.just(encodedPresignedUrlPayload));
        ArgumentCaptor<SingleMessage<TLObject>> singleMessageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        Mockito.when(errorMessageHandlerRx.processMessage(any(), singleMessageCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));
        PowerMockito.when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                        anyString(), any(Message.class), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        int numNestedErrorPayloads = 5;
        mpfIntermediateMessage.getMessage().setPayload(MPFBaseUtil.createMockNestedErrorPayload(numNestedErrorPayloads,
                mpfS3Payload, DECIDER_MESSAGE_TYPE_PRESIGNED_URL));
        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
        EnvironmentManagerMpfErrorPayloadV1 capturedErrorPayload =
                (EnvironmentManagerMpfErrorPayloadV1) singleMessageCaptor.getValue().getPayload();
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
                anyString(), any(Message.class), any(MPFS3Client.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                anyString(), any(MPFS3Client.class));
    }

    @Test
    public void errorResponseSendRequestTest_legacyMessage() {
        Message legacyMessage = MPFBaseUtil.createMockLegacyMessage(message);
        MPFIntermediateMessageV2 legacyIntermediateMessage = new MPFIntermediateMessageV2(legacyMessage, contextReqs);
        Message legacyParentMessage = MPFBaseUtil.createMockLegacyMessage(parentMessage);
        Message legacyGrandParentMessage = MPFBaseUtil.createMockLegacyMessage(grandParentMessage);
        when(mpfs3Helper.getMPFMessageFromS3(eq(legacyMessage.determineS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class))).thenReturn(Single.just(Json.encode(legacyMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(eq(legacyParentMessage.determineS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(legacyParentMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(eq(legacyGrandParentMessage.determineS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(legacyGrandParentMessage)));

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

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(legacyIntermediateMessage)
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
        assertEquals(processedMessage.getContextVariables().size(), 2);
        assertEquals(processedMessage.getContextVariables(), parentMessage.getContextVariables());

        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(messageCaptor.capture(),
                eq(parentMessage.getS3MessageKey()), any(MPFS3Client.class));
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
                .processMessage(mpfIntermediateMessage)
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
        assertEquals(processedMessage.getContextVariables(), parentMessage.getContextVariables());

        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(any(Message.class),
                eq(parentMessage.getS3MessageKey()), any(MPFS3Client.class));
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
                .processMessage(mpfIntermediateMessage)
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
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> "app-name:decider-service:v1".equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                        .getMessageType()))
                .assertValue(val -> IllegalArgumentException.class.getCanonicalName()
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

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> (value.size() == 2))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getPayload(), "hello apt"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(1)).getMessageType(),
                        MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V3_TYPE));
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
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getPayload(), "hello apt"));
    }

    @Test
    public void noDecisionMessageWithoutStackFailureTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        message.setStack(Collections.emptyList());
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), anyString(), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(createMockGetObjectResponse(Json.encode(message), VERSION_ID)));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertError(IllegalStateException.class);
    }

    @Test
    public void noDecisionMessageWithStackTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void transientExceptionUpdateParentTest() {
        MessageChildListEntry originalChildListEntry = parentMessage.getS3Details().getChildList().get(0);
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException("Expected")));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage)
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
        Mockito.verify(mpfs3Helper, times(4)).saveMPFMessageToS3(any(Message.class), anyString(),
                any(MPFS3Client.class));
        Mockito.verify(mpfs3Helper, times(0)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), anyString(), any(MPFS3Client.class), any(ContextLogger.class));
        Mockito.verify(mpfs3Helper, times(5)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), any(MPFS3Client.class));
        Mockito.verify(mpfs3Helper, times(4)).getMPFMessageFromS3(anyString(),
                any(MPFS3Client.class), any(ContextLogger.class));
    }

    @Test
    public void errorReadingOriginalMessageTest() {
        String expectedRequestVersionId = "errorReadingOriginalMessageTest-requestVersionId";
        MessageUtils.getLatestMessageStackEntry(message).setS3VersionId(expectedRequestVersionId);
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), anyString(), anyLong(), anyString(),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.error(new RuntimeException()));

        when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException("Expected")));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertError(RuntimeException.class);
        verify(errorMessageHandlerRx, times(0))
                .processMessage(any(), any());
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString(), any(MPFS3Client.class));
        verify(mpfs3Helper, times(2)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), any(MPFS3Client.class));
        verify(mpfs3Helper, times(2)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), anyString(), any(MPFS3Client.class), any(ContextLogger.class));
    }

    @Test
    public void errorReadingLatestMessageTest() {
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), anyString(), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.error(new RuntimeException()));

        when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException("Expected")));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertError(RuntimeException.class);
        verify(errorMessageHandlerRx, times(0))
                .processMessage(any(), any());
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString(), any(MPFS3Client.class));
        verify(mpfs3Helper, times(2)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), any(MPFS3Client.class));
        verify(mpfs3Helper, times(0)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), anyString(), any(MPFS3Client.class), any(ContextLogger.class));
    }

    @Test
    public void errorWithDecodeMessageTest() {
        String expectedRequestVersionId = "errorWithDecodeMessageTest-requestVersionId";
        MessageUtils.getLatestMessageStackEntry(message).setS3VersionId(expectedRequestVersionId);
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), anyString(), anyLong(), anyString(),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just("not json"));
        when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new MPFRetryableException("Expected")));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertError(DecodeException.class);
        verify(errorMessageHandlerRx, times(0))
                .processMessage(any(), any());
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString(), any(MPFS3Client.class));
        verify(mpfs3Helper, times(2)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), anyString(), any(MPFS3Client.class), any(ContextLogger.class));
    }

    @Test
    public void messageInErrorNoStackTest() {
        message.setStack(Collections.emptyList());

        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), anyString(), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(createMockGetObjectResponse(Json.encode(message), VERSION_ID)));
        when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException("Expected")));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertError(IllegalStateException.class);
        verify(errorMessageHandlerRx, times(0))
                .processMessage(any(), any());
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString(), any(MPFS3Client.class));
        verify(mpfs3Helper, times(0)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), any(MPFS3Client.class));

    }

    @Test
    public void messageInErrorParentNoStackTest() {
        parentMessage.setStack(Collections.emptyList());

        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), anyString(), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(createMockGetObjectResponse(Json.encode(parentMessage), VERSION_ID)));
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(parentMessage)));

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException("Expected")));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage).test().awaitCount(1)
                .assertError(MPFRetryableException.class);
        Mockito.verify(errorMessageHandlerRx, times(4))
                .processMessage(any(), any());
        Mockito.verify(mpfs3Helper, times(4)).saveMPFMessageToS3(any(Message.class), anyString(),
                any(MPFS3Client.class));
        Mockito.verify(mpfs3Helper, times(5)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), any(MPFS3Client.class));
        Mockito.verify(mpfs3Helper, times(4)).getMPFMessageFromS3(anyString(),
                any(MPFS3Client.class), any(ContextLogger.class));
        Mockito.verify(mpfs3Helper, times(0)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), anyString(), any(MPFS3Client.class), any(ContextLogger.class));
    }

    @Test
    public void parentNoChildListTest() {
        parentMessage.getS3Details().setChildList(Collections.emptyList());

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException("Expected")));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage).test().awaitCount(1).assertNoErrors()
                .assertValue(val -> "app-name:decider-service:v1".equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                        .getMessageType()));

        Mockito.verify(errorMessageHandlerRx, times(4))
                .processMessage(any(), any());
        Mockito.verify(mpfs3Helper, times(4)).saveMPFMessageToS3(any(Message.class), anyString(),
                any(MPFS3Client.class));
        Mockito.verify(mpfs3Helper, times(5)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), any(MPFS3Client.class));
        Mockito.verify(mpfs3Helper, times(4)).getMPFMessageFromS3(anyString(),
                any(MPFS3Client.class), any(ContextLogger.class));
    }

    @Test
    public void errorS3WriteTest() {
        when(mpfs3Helper.saveMPFMessageToS3(messageCaptor.capture(), anyString(), any(MPFS3Client.class)))
                .thenReturn(Single.error(new RuntimeException()));

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException("Expected")));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage).test().awaitCount(1).assertNoErrors()
                .assertValue(val -> DECIDER_MESSAGE_SERVICE.equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                        .getMessageType()));

        Mockito.verify(errorMessageHandlerRx, times(4))
                .processMessage(any(), any());
        Mockito.verify(mpfs3Helper, times(4)).saveMPFMessageToS3(any(Message.class), anyString(),
                any(MPFS3Client.class));
        Mockito.verify(mpfs3Helper, times(5)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), any(MPFS3Client.class));
        Mockito.verify(mpfs3Helper, times(4)).getMPFMessageFromS3(anyString(),
                any(MPFS3Client.class), any(ContextLogger.class));
    }


    @Test
    public void errorInvalidPresignedUrlFailureTest() {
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

        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Completable.error(new MPFBadRequestException("Failed to copy presigned url field")))
                .thenReturn(Completable.complete());

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertValue(val -> DECIDER_MESSAGE_SERVICE.equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                        .getMessageType()))
                .assertValue(val -> !((Message) val.get(0)).getMessageError().isRetryableError())
                .assertValue(val -> {
                    EnvironmentManagerMpfErrorPayloadV1 payload = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV1.class);
                    return payload.getData().getErrorMessage().equals("Failed to copy presigned url field")
                            && MPFBadRequestException.class.getCanonicalName()
                            .equals(payload.getData().getExceptionClass());
                });

        verify(mpfs3Helper, times(2)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(MPFS3Client.class), any(ContextLogger.class));
        verify(errorMessageHandlerRx, times(1)).processMessage(any(), any());
    }

    @Test
    public void transientExceptionFailureTest() {
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException("TRANSIENT_ERROR_MESSAGE")));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> DECIDER_MESSAGE_SERVICE.equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                        .getMessageType()))
                .assertValue(val -> !((Message) val.get(0)).getMessageError().isRetryableError())
                .assertValue(val -> {
                    EnvironmentManagerMpfErrorPayloadV1 payload = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV1.class);
                    EnvironmentManagerMpfErrorPayloadV1 initiatingPayload = Json.decodeValue(payload.getData().getInitiatingPayload(),
                            EnvironmentManagerMpfErrorPayloadV1.class);
                    return MPFRetryableException.class.getCanonicalName().equals(payload.getData().getExceptionClass())
                            && payload.getData().getErrorMessage().equals("TRANSIENT_ERROR_MESSAGE")
                            && initiatingPayload.getData().getMessageProcessingId().equals(message.getMessageProcessingId());
                });

        Mockito.verify(errorMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                .processMessage(any(), any());
    }

    @Test
    public void transientExceptionFailurePresignedUrlTest() {
        String mpfS3Payload = com.tracelink.dnp.utils.parser.Json
                .encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location")).get();
        List<String> mockPresignedUrlPayloads =
                MPFBaseUtil.createMockTlObjectsWithPresignedUrls(EnvironmentUtils.getMessageRetries() + 1)
                        .stream().map(Json::encode).collect(Collectors.toList());
        when(mpfs3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(), anyString(), any(MPFS3Client.class)))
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
                .thenReturn(Single.error(new MPFRetryableException("TRANSIENT_ERROR_MESSAGE")));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> DECIDER_MESSAGE_SERVICE.equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                        .getMessageType()))
                .assertValue(val -> !((Message) val.get(0)).getMessageError().isRetryableError());

        verify(errorMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                .processMessage(any(), singleMessageCaptor.capture());
        verify(mpfs3Helper, times(EnvironmentUtils.getMessageRetries() + 1))
                .generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(), anyString(),
                        any(MPFS3Client.class));
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(MPFS3Client.class), any(ContextLogger.class));
    }

    @Test
    public void permanentExceptionFailureTest() {
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MessageProcessException("PERMANENT_ERROR_MESSAGE", new HashMap<>())));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> DECIDER_MESSAGE_SERVICE.equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                        .getMessageType()))
                .assertValue(val -> {
                    EnvironmentManagerMpfErrorPayloadV1 payload = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV1.class);
                    return "PERMANENT_ERROR_MESSAGE".equals(payload.getData().getErrorMessage())
                            && MessageProcessException.class.getCanonicalName().equals(payload.getData()
                            .getExceptionClass());
                });

        Mockito.verify(errorMessageHandlerRx, times(1))
                .processMessage(any(), any());
    }

    @Test
    public void invalidResponseMessageFailureTest() {
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(new TLDeciderReturnV2()
                        .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE)
                        .withRequest(new TLRequestMessageV2().withPayload(new MessagePayload()))));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> DECIDER_MESSAGE_SERVICE.equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                        .getMessageType()))
                .assertValue(val -> {
                    EnvironmentManagerMpfErrorPayloadV1 payload = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV1.class);
                    return "messageType on outgoing response is empty".equals(payload.getData().getErrorMessage())
                            && IllegalArgumentException.class.getCanonicalName().equals(payload.getData()
                            .getExceptionClass());
                });

        Mockito.verify(errorMessageHandlerRx, times(1))
                .processMessage(any(), any());
    }

    @Test
    public void handlerThrowExceptionFailureTest() {
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> DECIDER_MESSAGE_SERVICE.equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                        .getMessageType()))
                .assertValue(val -> {
                    EnvironmentManagerMpfErrorPayloadV1 payload = Json.decodeValue(((Message) val.get(0)).getPayload(),
                            EnvironmentManagerMpfErrorPayloadV1.class);
                    return "Illegal State".equals(payload.getData().getErrorMessage())
                            && IllegalStateException.class.getCanonicalName().equals(payload.getData()
                            .getExceptionClass());
                });

        Mockito.verify(errorMessageHandlerRx, times(1))
                .processMessage(any(), any());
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
    public static class HandlerPayloadNotification implements TLErrorMessageHandlerRxV2<SingleMessage<TestHandlerPayload>> {

        @Override
        public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                             SingleMessage<TestHandlerPayload> payload) {
            TestHandlerPayload payload1 = payload.getPayload();
            return Single.just(new TLDeciderReturnV2());
        }
    }

    public static class TestHandlerPayload implements TLObject {
        private String name;
        private String id;

        public TestHandlerPayload() {}

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }
    }
}
