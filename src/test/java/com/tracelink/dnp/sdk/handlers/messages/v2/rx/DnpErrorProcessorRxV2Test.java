/*
 * Copyright (C) 2022. TraceLink Inc.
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
import com.tracelink.dnp.api.exceptions.MPFRetryableException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.Data;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.sdk.appregister.HandlerStyle;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageErrorDetails;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MessagePayload;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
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

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.AUTHZ_TOKEN_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONTEXTUAL_OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@RunWith(PowerMockRunner.class)
@PrepareForTest({
        JsonSchemaManager.class, MPFS3Helper.class, DnpBaseMessageProcessorV2.class, MessageUtils.class
})
public class DnpErrorProcessorRxV2Test extends MPFTestBaseHelper {
    public static final String ERROR_MSG = "ErrorMsg";
    public static final String ERROR_CODE = "500";
    public static final String EXCEPTION_CLASS = "java.io.IOException";
    public static final String ERROR_LOCALIZATION_KEY = "en";
    public static final String MT_1 = "mt1";
    public static final String MS_1 = "ms1";
    private volatile TLErrorMessageHandlerRxV2<SingleMessage<TLObject>> errorMessageHandlerRx;
    private volatile DnpDeciderErrorMessageProcessorRxV2 dnpDeciderErrorMessageProcessorRxV2;
    private EventHeaders eventHeaders;
    private Message message;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private Message parentMessage;
    private Message grandParentMessage;
    private MPFIntermediateMessageV2 responseMpfIntermediateMessage;
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";
    private static MPFS3Helper mpfs3Helper;
    private ArgumentCaptor<String> messageCaptor;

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
        message = MPFBaseUtil.createMockErrorMessage(logger);
        message.setMessageError(new MessageError().withErrorMessage(ERROR_MSG).withErrorCode(ERROR_CODE)
                .withExceptionClass(EXCEPTION_CLASS).withErrorLocalizationKey(ERROR_LOCALIZATION_KEY));
        message.setPayload(Json.encode(new EnvironmentManagerMpfErrorPayloadV1()
                .withData(new Data().withMessageProcessingStartedTime(Instant.now().getEpochSecond())
                        .withMessageProcessingId(message.getMessageProcessingId()))));
        message.withPayloadSchemaName(MPF_DECIDER_ERROR_MESSAGE_TYPE + ":v1");
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);
        Mockito.when(messageHeaders.messageType()).thenReturn(message.getMessageType());
        parentMessage = MPFBaseUtil.createMockDeciderResponseMessage(logger);
        parentMessage.setMessageError(new MessageError().withErrorMessage(ERROR_MSG).withErrorCode(ERROR_CODE)
                .withExceptionClass(EXCEPTION_CLASS).withErrorLocalizationKey(ERROR_LOCALIZATION_KEY));
        parentMessage.setPayload(Json.encode(new EnvironmentManagerMpfErrorPayloadV1()
                .withData(new Data().withMessageProcessingStartedTime(Instant.now().getEpochSecond())
                        .withMessageProcessingId(message.getMessageProcessingId()))));

        Map<String, String> mockContextVariables = new HashMap<>();
        mockContextVariables.put("storedKey1", "storedValue1");
        mockContextVariables.put("storedKey2", "storedValue2");
        grandParentMessage = (Message) MPFBaseUtil.createMockDeciderMessage(logger)
                .withContextVariables(mockContextVariables);
        grandParentMessage.setStack(parentMessage.getStack().subList(0, 1));
        List<MessageChildListEntry> childList = new ArrayList<>();
        childList.add((MessageChildListEntry) new MessageChildListEntry()
                .withMessageType(MT_1).withMessageService(MS_1)
                .withMessageProcessingId(message.getMessageProcessingId()));
        parentMessage.getS3Details().setChildList(childList);
        responseMpfIntermediateMessage = new MPFIntermediateMessageV2(parentMessage, contextReqs);

        message.getStack().get(message.getStack().size() - 1)
                .withMessageProcessingId(parentMessage.getMessageProcessingId())
                .withMessageProcessingStartedTime(parentMessage.getMessageProcessingStartedTime())
                .withDataspace(parentMessage.getContext().getHeaders().getDataspace())
                .withOwnerId(parentMessage.getContext().getPublishingOwnerId())
                .withApplicationOwnerId(parentMessage.getContext().getHeaders().getContext().getOwnerId());
        parentMessage.getStack().get(parentMessage.getStack().size() - 1)
                .withMessageProcessingId(grandParentMessage.getMessageProcessingId())
                .withMessageProcessingStartedTime(grandParentMessage.getMessageProcessingStartedTime())
                .withDataspace(grandParentMessage.getContext().getHeaders().getDataspace())
                .withOwnerId(grandParentMessage.getContext().getPublishingOwnerId())
                .withApplicationOwnerId(grandParentMessage.getContext().getHeaders().getContext().getOwnerId());
        mpfs3Helper = mock(MPFS3Helper.class);
        try {
            whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3Helper);
        } catch (Exception e) {
            Assert.fail("MPFS3Helper initialization failed: " + Arrays.toString(e.getStackTrace()));
        }

        messageCaptor = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(messageCaptor.capture(), anyString(), any(MPFS3Client.class)))
                .thenReturn(Single.just(message.getS3MessageKey()));

        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(parentMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(parentMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentMessage)));

        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(message.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(message)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(message.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(message)));

        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(grandParentMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(grandParentMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(grandParentMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(grandParentMessage)));

        when(mpfs3Helper.getAndDecodeS3File(anyString(), anyLong(), anyString(), anyString(), any(MPFS3Client.class),
                any(ContextLogger.class)))
                .thenCallRealMethod();
        when(mpfs3Helper.getAndDecodeS3File(anyString(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenCallRealMethod();

        Vertx vertx = mock(Vertx.class);
        JsonObject moduleConfig = mock(JsonObject.class);
        MessageHandler messageHandler = new MessageHandler();
        messageHandler.setHandlerType("error");
        messageHandler.setMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE);
        messageHandler.setMessageService(DEFAULT_ERROR_DECIDER_MESSAGE_SERVICE);
        messageHandler.setHandlerStyle(HandlerStyle.RX);
        messageHandler.setHandlerVersion(2);
        messageHandler.setDisableTranslation(false);
        DnpMessageProcessorV2Builder messageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(errorMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(errorMessageHandlerRx));
        dnpDeciderErrorMessageProcessorRxV2 = new DnpDeciderErrorMessageProcessorRxV2(messageProcessorBuilder);
        dnpDeciderErrorMessageProcessorRxV2 = spy(dnpDeciderErrorMessageProcessorRxV2);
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
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 1);

        ArgumentCaptor<String> messageCaptor = ArgumentCaptor.forClass(String.class);
        verify(mpfs3Helper, times(1)).getMPFMessageFromS3(
                ArgumentMatchers.same(parentMessage.getMessageProcessingId()), anyString(), anyString(), anyLong(),
                any(MPFS3Client.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).getMPFMessageFromS3(ArgumentMatchers.eq(parentMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(messageCaptor.capture(),
                ArgumentMatchers.eq(parentMessage.getS3MessageKey()), any(MPFS3Client.class));
        Message savedMessage = Json.decodeValue(messageCaptor.getValue(), Message.class);
        assertEquals(savedMessage.getMessageProcessingId(), parentMessage.getMessageProcessingId());
        assertEquals(savedMessage.getS3MessageKey(), parentMessage.getS3MessageKey());
        assertEquals(savedMessage.getContextVariables().size(), 2);
        assertEquals(savedMessage.getContextVariables().get("TestKey1"), "TestValue1");
        assertEquals(savedMessage.getContextVariables().get("TestKey2"), "TestValue2");
    }

    @Test
    public void errorResponseSendRequestTest() {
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
        ArgumentCaptor<String> messageCaptor = ArgumentCaptor.forClass(String.class);

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(responseMpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageType(), "app-name:decider:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageType(), "app-name:decider-response:v1"));

        verify(errorMessageHandlerRx, times(1)).processMessage(any(DnpContextRx.class),
                singleMessageCaptor.capture());
        SingleMessage<TLObject> processedMessage = singleMessageCaptor.getValue();
        assertEquals(processedMessage.getContextVariables().size(), 2);
        assertEquals(processedMessage.getContextVariables(), grandParentMessage.getContextVariables());

        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(messageCaptor.capture(),
                ArgumentMatchers.eq(grandParentMessage.getS3MessageKey()), any(MPFS3Client.class));
        Message savedMessage = Json.decodeValue(messageCaptor.getValue(), Message.class);
        assertEquals(savedMessage.getS3MessageKey(), grandParentMessage.getS3MessageKey());
        assertEquals(savedMessage.getMessageProcessingId(), grandParentMessage.getMessageProcessingId());
        assertEquals(savedMessage.getContextVariables().size(), 2);
        assertEquals(savedMessage.getContextVariables().get("TestKey1"), "TestValue1");
        assertEquals(savedMessage.getContextVariables().get("TestKey2"), "TestValue2");
    }

    @Test
    public void errorResponseSendRequestTest_legacyMessage() {
        Message legacyMessage = MPFBaseUtil.createMockLegacyMessage(responseMpfIntermediateMessage.getMessage());
        MPFIntermediateMessageV2 legacyIntermediateMessage = new MPFIntermediateMessageV2(legacyMessage, contextReqs);
        Message legacyGrandParentMessage = MPFBaseUtil.createMockLegacyMessage(grandParentMessage);
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(legacyMessage.determineS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class))).thenReturn(Single.just(Json.encode(legacyMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(legacyGrandParentMessage.determineS3MessageKey()),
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
        ArgumentCaptor<String> messageCaptor = ArgumentCaptor.forClass(String.class);

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(legacyIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageType(), "app-name:decider:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageType(), "app-name:decider-response:v1"));

        verify(errorMessageHandlerRx, times(1)).processMessage(any(DnpContextRx.class),
                singleMessageCaptor.capture());
        SingleMessage<TLObject> processedMessage = singleMessageCaptor.getValue();
        assertEquals(processedMessage.getContextVariables().size(), 2);
        assertEquals(processedMessage.getContextVariables(), grandParentMessage.getContextVariables());

        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(messageCaptor.capture(),
                ArgumentMatchers.eq(grandParentMessage.getS3MessageKey()), any(MPFS3Client.class));
        Message savedMessage = Json.decodeValue(messageCaptor.getValue(), Message.class);
        assertEquals(savedMessage.getMessageProcessingId(), grandParentMessage.getMessageProcessingId());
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
                .processMessage(responseMpfIntermediateMessage)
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
        assertEquals(processedMessage.getContextVariables(), grandParentMessage.getContextVariables());

        verify(mpfs3Helper, times(2)).saveMPFMessageToS3(anyString(),
                ArgumentMatchers.eq(grandParentMessage.getS3MessageKey()), any(MPFS3Client.class));
    }

    @Test
    public void errorResponseEmptyTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2());

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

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
                        "message-service-manager:submit-message-timer:v2"));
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
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), anyString(), anyLong(), any(MPFS3Client.class),
                any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(message)));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertFailure(err -> err instanceof IllegalStateException);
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
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException(new HashMap<>(), 503)));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage)
                .blockingGet();

        Mockito.verify(errorMessageHandlerRx, times(4))
                .processMessage(any(), any());
        Message savedMessage = Json.decodeValue(messageCaptor.getValue(), Message.class);
        assertEquals(1, savedMessage.getS3Details().getHistory().size());
        assertEquals(0, savedMessage.getS3Details().getChildList().size());
        assertEquals(MS_1, savedMessage.getS3Details().getHistory().get(0).getMessageService());
        assertEquals(MT_1, savedMessage.getS3Details().getHistory().get(0).getMessageType());
        MessageErrorDetails details = savedMessage.getS3Details().getHistory().get(0).getResponse()
                .getErrorDetails();
        assertEquals(ERROR_MSG, details.getErrorMessage());
        assertEquals(ERROR_CODE, details.getErrorCode());
        assertEquals(EXCEPTION_CLASS, details.getExceptionClass());
        assertEquals(ERROR_LOCALIZATION_KEY, details.getErrorLocalizationKey());
        Mockito.verify(mpfs3Helper, times(4)).saveMPFMessageToS3(anyString(), anyString(),
                any(MPFS3Client.class));
        Mockito.verify(mpfs3Helper, times(5)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class));
        Mockito.verify(mpfs3Helper, times(4)).getMPFMessageFromS3(anyString(),
                any(MPFS3Client.class), any(ContextLogger.class));
    }

    @Test
    public void errorReadingMessageTest() {
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), anyString(), anyLong(), any(MPFS3Client.class),
                any(ContextLogger.class)))
                .thenReturn(Single.error(new RuntimeException()));

        try {
            Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new MPFRetryableException(new HashMap<>(), 503)));

            dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage).blockingGet();
            fail();
        } catch (Exception e) {
            Mockito.verify(errorMessageHandlerRx, times(0))
                    .processMessage(any(), any());
            Mockito.verify(mpfs3Helper, times(0)).saveMPFMessageToS3(anyString(), anyString(),
                    anyString(), anyString(), anyLong(), any(MPFS3Client.class));
            Mockito.verify(mpfs3Helper, times(2)).getMPFMessageFromS3(anyString(), anyString(),
                    anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class));
            Assert.assertTrue(e instanceof RuntimeException);
        }
    }

    @Test
    public void errorWithDecodeMessageTest() {
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), anyString(), anyLong(), any(MPFS3Client.class),
                any(ContextLogger.class)))
                .thenReturn(Single.just("not json"));

        try {
            Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new MPFRetryableException(new HashMap<>(), 503)));

            dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage).blockingGet();
            fail();
        } catch (Exception e) {
            Mockito.verify(errorMessageHandlerRx, times(0))
                    .processMessage(any(), any());
            Mockito.verify(mpfs3Helper, times(0)).saveMPFMessageToS3(anyString(), anyString(),
                    anyString(), anyString(), anyLong(), any(MPFS3Client.class));
            Mockito.verify(mpfs3Helper, times(2)).getMPFMessageFromS3(anyString(), anyString(),
                    anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class));
            Assert.assertTrue(e.getCause() instanceof DecodeException);
        }
    }

    @Test
    public void messageInErrorNoStackTest() {
        message.setStack(Collections.emptyList());

        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), anyString(), anyLong(), any(MPFS3Client.class),
                any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(message)));

        try {
            Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new MPFRetryableException(new HashMap<>(), 503)));

            dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage).blockingGet();
            fail();
        } catch (Exception e) {
            Mockito.verify(errorMessageHandlerRx, times(0))
                    .processMessage(any(), any());
            Mockito.verify(mpfs3Helper, times(0)).saveMPFMessageToS3(anyString(), anyString(),
                    anyString(), anyString(), anyLong(), any(MPFS3Client.class));
            Mockito.verify(mpfs3Helper, times(0)).getMPFMessageFromS3(anyString(), anyString(),
                    anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class));
            Assert.assertTrue(e instanceof IllegalStateException);
        }
    }

    @Test
    public void messageInErrorParentNoStackTest() {
        parentMessage.setStack(Collections.emptyList());

        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), anyString(), anyLong(), any(MPFS3Client.class),
                any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentMessage)));

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException(new HashMap<>(), 503)));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage).test().awaitCount(1)
                .assertError(err -> err instanceof MPFRetryableException);
        Mockito.verify(errorMessageHandlerRx, times(4))
                .processMessage(any(), any());
        Mockito.verify(mpfs3Helper, times(4)).saveMPFMessageToS3(anyString(), anyString(),
                any(MPFS3Client.class));
        Mockito.verify(mpfs3Helper, times(5)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class));
        Mockito.verify(mpfs3Helper, times(4)).getMPFMessageFromS3(anyString(),
                any(MPFS3Client.class), any(ContextLogger.class));
    }

    @Test
    public void parentNoChildListTest() {
        parentMessage.getS3Details().setChildList(Collections.emptyList());

        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), anyString(), anyLong(), any(MPFS3Client.class),
                any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentMessage)));

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException(new HashMap<>(), 503)));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage).test().awaitCount(1).assertNoErrors()
                .assertValue(val -> "app-name:decider-service:v1".equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                        .getMessageType()));

        Mockito.verify(errorMessageHandlerRx, times(4))
                .processMessage(any(), any());
        Mockito.verify(mpfs3Helper, times(4)).saveMPFMessageToS3(anyString(), anyString(),
                any(MPFS3Client.class));
        Mockito.verify(mpfs3Helper, times(5)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class));
        Mockito.verify(mpfs3Helper, times(4)).getMPFMessageFromS3(anyString(),
                any(MPFS3Client.class), any(ContextLogger.class));
    }

    @Test
    public void errorS3WriteTest() {
        when(mpfs3Helper.saveMPFMessageToS3(messageCaptor.capture(), anyString(), any(MPFS3Client.class)))
                .thenReturn(Single.error(new RuntimeException()));

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException(new HashMap<>(), 503)));

        dnpDeciderErrorMessageProcessorRxV2.processMessage(mpfIntermediateMessage).test().awaitCount(1).assertNoErrors()
                .assertValue(val -> "app-name:decider-service:v1".equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE_TYPE.equals(((Message) val.get(0))
                        .getMessageType()));

        Mockito.verify(errorMessageHandlerRx, times(4))
                .processMessage(any(), any());
        Mockito.verify(mpfs3Helper, times(4)).saveMPFMessageToS3(anyString(), anyString(),
                any(MPFS3Client.class));
        Mockito.verify(mpfs3Helper, times(5)).getMPFMessageFromS3(anyString(), anyString(),
                anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class));
        Mockito.verify(mpfs3Helper, times(4)).getMPFMessageFromS3(anyString(),
                any(MPFS3Client.class), any(ContextLogger.class));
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
                .assertValue(val -> "app-name:decider-service:v1".equals(((Message) val.get(0)).getMessageService()))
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
    public void handlerThrowExceptionFailureTest() {
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        dnpDeciderErrorMessageProcessorRxV2
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> "app-name:decider-service:v1".equals(((Message) val.get(0)).getMessageService()))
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
}
