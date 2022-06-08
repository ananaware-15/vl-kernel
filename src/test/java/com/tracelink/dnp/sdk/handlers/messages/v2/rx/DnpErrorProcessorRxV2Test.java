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
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFRetryableException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.Data;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.sdk.appregister.HandlerStyle;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.models.moduledef.MessageHandler;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.MessageS3Detail;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MessagePayload;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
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

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MPF_DECIDER_ERROR_MESSAGE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doReturn;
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
    public static final String MT_1 = "mt1";
    public static final String MS_1 = "ms1";
    private volatile TLErrorMessageHandlerRxV2<SingleMessage<TLObject>> errorMessageHandlerRx;
    private volatile DnpErrorProcessorRxV2 dnpErrorProcessorRx;
    private Message message;
    private Message responseMessage;
    private Message messageInError;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private Message parentMessage;
    private MPFIntermediateMessageV2 responseMpfIntermediateMessage;
    private Message errorMessage;
    private MPFIntermediateMessageV2 errorMpfIntermediateMessage;
    private DnpContextRx context = mock(DnpContextRx.class);
    private Headers headers;
    private EventHeaders eventHeaders;
    private MessageHeaders messageHeaders;
    private static ClassLoader classLoader;
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";
    private static MPFS3Helper mpfs3Helper;
    private ArgumentCaptor<String> messageCaptor;
    private ArgumentCaptor<SingleMessage> singleMessageCaptor;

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
        classLoader = mock(ClassLoader.class);
        Class clazz = EnvironmentManagerMpfErrorPayloadV1.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();
        init();
    }


    public void init() {
        super.init();
        errorMessageHandlerRx = mock(ErrorDecider.class);
        context = mock(DnpContextRx.class);
        ContextLogger logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        headers = mock(Headers.class);
        eventHeaders = mock(EventHeadersImpl.class);
        messageHeaders = mock(MessageHeaders.class);
        Mockito.when(context.headers()).thenReturn(headers);
        Mockito.when(context.headers().event()).thenReturn(eventHeaders);
        Mockito.when(context.headers().message()).thenReturn(messageHeaders);
        messageInError = MPFBaseUtil.createMockActivityMessage(logger);
        messageInError.setMessageProcessingId("failed-request-id");
        message = MPFBaseUtil.createMockDeciderMessage(logger);
        message.setMessageError(new MessageError().withErrorMessage(ERROR_MSG).withErrorCode(ERROR_CODE)
                .withExceptionClass(EXCEPTION_CLASS).withErrorLocalizationKey(ERROR_LOCALIZATION_KEY));
        message.setPayload(Json.encode(new EnvironmentManagerMpfErrorPayloadV1()
                .withData(new Data().withMessageProcessingStartedTime(Instant.now().getEpochSecond())
                        .withMessageProcessingId(message.getMessageProcessingId()))));
        message.withPayloadSchemaName(MPF_DECIDER_ERROR_MESSAGE);
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);
        Mockito.when(messageHeaders.messageType()).thenReturn(message.getMessageType());
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);
        parentMessage = MPFBaseUtil.createMockDeciderResponseMessage(logger);
        parentMessage.setMessageError(new MessageError().withErrorMessage(ERROR_MSG).withErrorCode(ERROR_CODE)
                .withExceptionClass(EXCEPTION_CLASS).withErrorLocalizationKey(ERROR_LOCALIZATION_KEY));
        parentMessage.setPayload(Json.encode(new EnvironmentManagerMpfErrorPayloadV1()
                .withData(new Data().withMessageProcessingStartedTime(Instant.now().getEpochSecond())
                        .withMessageProcessingId(message.getMessageProcessingId()))));
        List<MessageChildListEntry> childList = new ArrayList<>();
        childList.add((MessageChildListEntry) new MessageChildListEntry()
                .withMessageType(MT_1).withMessageService(MS_1));
        parentMessage.getS3Details().setChildList(childList);
        responseMpfIntermediateMessage = new MPFIntermediateMessageV2(parentMessage, contextReqs);
        errorMessage = MPFBaseUtil.createMockErrorResponseMessage(logger);
        errorMessage.getS3Details().setChildList(childList);
        errorMessage.setMessageError(new MessageError().withErrorMessage(ERROR_MSG).withErrorCode(ERROR_CODE)
                .withExceptionClass(EXCEPTION_CLASS).withErrorLocalizationKey(ERROR_LOCALIZATION_KEY));
        errorMpfIntermediateMessage = new MPFIntermediateMessageV2(errorMessage, contextReqs);


        mpfs3Helper = mock(MPFS3Helper.class);
        try {
            whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3Helper);
        } catch (Exception e) {
            Assert.fail("MPFS3Helper initialization failed: " + Arrays.toString(e.getStackTrace()));
        }

        messageCaptor = ArgumentCaptor.forClass(String.class);
        singleMessageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        when(mpfs3Helper.saveMPFMessageToS3(messageCaptor.capture(),
                any(DNPMessageHeaderInternal.class),
                anyString(), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(message.getMessageProcessingId()));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(message.getMessageProcessingId()),
                any(DNPMessageHeaderInternal.class), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(message)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(parentMessage.getMessageProcessingId()),
                any(DNPMessageHeaderInternal.class), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(parentMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(messageInError.getMessageProcessingId()),
                any(DNPMessageHeaderInternal.class), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(messageInError)));
        when(mpfs3Helper.getAndDecodeS3File(any(),
                anyLong(), any(DNPMessageHeaderInternal.class),
                any(MPFS3Client.class))).thenCallRealMethod();

        Vertx vertx = mock(Vertx.class);
        JsonObject moduleConfig = mock(JsonObject.class);
        MessageHandler messageHandler = new MessageHandler();
        messageHandler.setHandlerType("error");
        messageHandler.setMessageType(MPF_DECIDER_ERROR_MESSAGE);
        messageHandler.setMessageService(DEFAULT_DECIDER_MESSAGE_TYPE);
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
        dnpErrorProcessorRx = new DnpErrorProcessorRxV2(messageProcessorBuilder);
        dnpErrorProcessorRx = spy(dnpErrorProcessorRx);
        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());

        initTLBuilderMock(context, mpfIntermediateMessage);
        initTranslationMocks(message, context, logger);

        mpfIntermediateMessage.getMessage().setPayload(Json.encode(new EnvironmentManagerMpfErrorPayloadV1()
                .withData(new Data().withMessageProcessingStartedTime(Instant.now().getEpochSecond())
                        .withMessageProcessingId(message.getMessageProcessingId()))));

        try {
            doReturn(Single.just(mpfIntermediateMessage)).when(dnpErrorProcessorRx, "getMessageWithUpdatedHistory",
                    any(MPFIntermediateMessageV2.class), any(Message.class), any(Message.class),
                    any(DNPMessageHeaderInternal.class));
        } catch (Exception e) {
            Assert.fail("Failed to mock getMessageWithUpdatedHistory. Error: " + e);
        }
        try {
            doReturn(Completable.complete()).when(dnpErrorProcessorRx, "updateS3FileForOutgoingRequests",
                    any(MPFIntermediateMessageV2.class), anyList(), any());
        } catch (Exception e) {
            Assert.fail("Failed to mock updateChildListInS3. Error: " + e);
        }
    }

    @After
    public void clean() {

    }

    @Test
    public void deciderPositiveTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpErrorProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 1);
    }

    @Test
    public void deciderResponseTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE_ONE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setRequestList(List.of(requestMessage));

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpErrorProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 1)
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingId().equals(getS3IdForMessage()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingStartedTime()
                        == getProcessingStartedTimeForMessage());
    }

    @Test
    public void deciderResponseSendRequestTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        Message parentDeciderMessage = MPFBaseUtil.createMockDeciderMessage(context.log()).withS3Details(
                new MessageS3Detail().withChildList(new ArrayList<>(List.of(MessageChildListEntry
                        .convertToChildListEntry(message)))));

        parentDeciderMessage.setMessageProcessingId("parent-id");

        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(parentDeciderMessage.getMessageProcessingId()),
                any(DNPMessageHeaderInternal.class), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage)));

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpErrorProcessorRx
                .processMessage(responseMpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageType(), "app-name:decider:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageType(), "app-name:decider:v1"));

        verify(errorMessageHandlerRx, times(1)).processMessage(any(DnpContextRx.class),
                singleMessageCaptor.capture());
        SingleMessage<TLObject> capturedSingleMessage = singleMessageCaptor.getValue();
        assertEquals(capturedSingleMessage.getContextVariables(), parentDeciderMessage.getContextVariables());
        assertEquals(capturedSingleMessage.getContextVariables().size(), 2);
    }

    @Test
    public void deciderResponseEmptyTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2());

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpErrorProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> value.size() == 0);
    }

    @Test
    public void deciderResponseNonEmptyContextVariablesTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2());
        returnSuccess.withContextVariable("Key", "Value");

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpErrorProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertError(err -> err instanceof IllegalArgumentException);
    }

    @Test
    public void deciderTranslatePositiveTest() {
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

        dnpErrorProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getPayload(), "hello apt"));
    }

    @Test
    public void noDecisionMessageFailureTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        message.setStack(Collections.emptyList());
        when(mpfs3Helper.getMPFMessageFromS3(anyString(),
                any(DNPMessageHeaderInternal.class), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(message)));

        dnpErrorProcessorRx.processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertFailure(err -> err instanceof MPFBadRequestException);
        ;
    }

    @Test
    public void noDecisionMessageWithStackTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpErrorProcessorRx.processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.size() == 1)
                .assertValue(val -> ((Message) val.get(0)).getMessageService()
                        .equals("app-name:decider-service:v1"))
                .assertValue(val -> ((Message) val.get(0)).getMessageType().equals(MPF_DECIDER_ERROR_MESSAGE));
    }

    @Test
    public void transientExceptionUpdateParentTest() {
        when(mpfs3Helper.getMPFMessageFromS3(anyString(),
                any(DNPMessageHeaderInternal.class), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(parentMessage)))
                .thenReturn(Single.just(Json.encode(errorMessage)));

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException(new HashMap<>(), 503)));

        dnpErrorProcessorRx.processMessage(errorMpfIntermediateMessage).blockingGet();
        fail();
        Mockito.verify(errorMessageHandlerRx, times(4))
                .processMessage(any(), any());

        try{
            PowerMockito.verifyPrivate(dnpErrorProcessorRx, atLeastOnce())
                    .invoke("getMessageWithUpdatedHistory", any(), any(Message.class), any(Message.class),
                            any(DNPMessageHeaderInternal.class));
            PowerMockito.verifyPrivate(dnpErrorProcessorRx, never())
                    .invoke("updateS3FileForOutgoingRequests", any(), any(), any(TLDeciderReturnV2.class));
        } catch (Exception err){
            Assert.fail("Failed to verify private method invocations. Error: " + err);
        }

    }

    @Test
    public void errorReadingMessageTest() {
        when(mpfs3Helper.getMPFMessageFromS3(anyString(),
                any(DNPMessageHeaderInternal.class), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.error(new RuntimeException()));

        try {
            Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new MPFRetryableException(new HashMap<>(), 503)));

            dnpErrorProcessorRx.processMessage(errorMpfIntermediateMessage).blockingGet();
            fail();
        } catch (Exception e) {
            Mockito.verify(errorMessageHandlerRx, never())
                    .processMessage(any(), any());
            Mockito.verify(mpfs3Helper, times(0))
                    .saveMPFMessageToS3(anyString(), any(DNPMessageHeaderInternal.class), anyString(), anyLong(),
                            any(MPFS3Client.class));
            Mockito.verify(mpfs3Helper, times(1))
                    .getMPFMessageFromS3(anyString(), any(DNPMessageHeaderInternal.class), anyLong(),
                            any(MPFS3Client.class));
            try{
                PowerMockito.verifyPrivate(dnpErrorProcessorRx, never())
                        .invoke("getMessageWithUpdatedHistory", any(), any(Message.class), any(Message.class),
                                any(DNPMessageHeaderInternal.class));
                PowerMockito.verifyPrivate(dnpErrorProcessorRx, never())
                        .invoke("updateS3FileForOutgoingRequests", any(), any(), any(TLDeciderReturnV2.class));
            } catch (Exception err){
                Assert.fail("Failed to verify private method invocations. Error: " + err);
            }
        }
    }

    @Test
    public void errorWithDecodeMessageTest() {
        when(mpfs3Helper.getMPFMessageFromS3(anyString(),
                any(DNPMessageHeaderInternal.class), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.just("not json"));

        try {
            Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new MPFRetryableException(new HashMap<>(), 503)));

            dnpErrorProcessorRx.processMessage(errorMpfIntermediateMessage).blockingGet();
            fail();
        } catch (Exception e) {
            Mockito.verify(errorMessageHandlerRx, never())
                    .processMessage(any(), any());
            Mockito.verify(mpfs3Helper, times(0))
                    .saveMPFMessageToS3(anyString(), any(DNPMessageHeaderInternal.class), anyString(), anyLong(),
                            any(MPFS3Client.class));
            Mockito.verify(mpfs3Helper, times(1))
                    .getMPFMessageFromS3(anyString(), any(DNPMessageHeaderInternal.class), anyLong(),
                            any(MPFS3Client.class));
            try {
                PowerMockito.verifyPrivate(dnpErrorProcessorRx, never())
                        .invoke("getMessageWithUpdatedHistory", any(), any(Message.class), any(Message.class),
                                any(DNPMessageHeaderInternal.class));
                PowerMockito.verifyPrivate(dnpErrorProcessorRx, never())
                        .invoke("updateS3FileForOutgoingRequests", any(), any(), any(TLDeciderReturnV2.class));
            } catch (Exception err) {
                Assert.fail("Failed to verify private method invocations. Error: " + err);
            }
        }
    }

    @Test
    public void messageInErrorNoStackTest() {
        message.setStack(Collections.emptyList());

        when(mpfs3Helper.getMPFMessageFromS3(anyString(),
                any(DNPMessageHeaderInternal.class), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(message)));

        try {
            Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new MPFRetryableException(new HashMap<>(), 503)));

            dnpErrorProcessorRx.processMessage(mpfIntermediateMessage).blockingGet();
            fail();
        } catch (Exception e) {
            Mockito.verify(errorMessageHandlerRx, times(4))
                    .processMessage(any(), any());
            Mockito.verify(mpfs3Helper, times(0))
                    .saveMPFMessageToS3(anyString(), any(DNPMessageHeaderInternal.class), anyString(), anyLong(),
                            any(MPFS3Client.class));
            Mockito.verify(mpfs3Helper, times(0))
                    .getMPFMessageFromS3(anyString(), any(DNPMessageHeaderInternal.class), anyLong(),
                            any(MPFS3Client.class));
            Assert.assertTrue(e.getCause() instanceof MPFRetryableException);
        }
    }

    @Test
    public void messageInErrorParentNoStackTest() {
        parentMessage.setStack(Collections.emptyList());

        when(mpfs3Helper.getMPFMessageFromS3(anyString(),
                any(DNPMessageHeaderInternal.class), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(parentMessage)));

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException(new HashMap<>(), 503)));

        dnpErrorProcessorRx.processMessage(mpfIntermediateMessage).test().awaitCount(1).assertNoErrors()
                .assertValue(val -> val.size() == 0);
        Mockito.verify(errorMessageHandlerRx, times(4))
                .processMessage(any(), any());
        Mockito.verify(mpfs3Helper, times(1))
                .saveMPFMessageToS3(anyString(), any(DNPMessageHeaderInternal.class), anyString(), anyLong(),
                        any(MPFS3Client.class));
        Mockito.verify(mpfs3Helper, times(1))
                .getMPFMessageFromS3(anyString(), any(DNPMessageHeaderInternal.class), anyLong(),
                        any(MPFS3Client.class));
    }

    @Test
    public void parentNoChildListTest() {
        parentMessage.getS3Details().setChildList(Collections.emptyList());

        when(mpfs3Helper.getMPFMessageFromS3(anyString(),
                any(DNPMessageHeaderInternal.class), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(parentMessage)));

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException(new HashMap<>(), 503)));

        dnpErrorProcessorRx.processMessage(mpfIntermediateMessage).test().awaitCount(1).assertNoErrors()
                .assertValue(val -> "app-name:decider-service:v1".equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE.equals(((Message) val.get(0)).getMessageType()));

        Mockito.verify(errorMessageHandlerRx, times(4))
                .processMessage(any(), any());
        Mockito.verify(mpfs3Helper, times(0))
                .saveMPFMessageToS3(anyString(), any(DNPMessageHeaderInternal.class), anyString(), anyLong(),
                        any(MPFS3Client.class));
        Mockito.verify(mpfs3Helper, times(1))
                .getMPFMessageFromS3(anyString(), any(DNPMessageHeaderInternal.class), anyLong(),
                        any(MPFS3Client.class));
    }

    @Test
    public void errorS3WriteTest() {
        when(mpfs3Helper.saveMPFMessageToS3(messageCaptor.capture(),
                any(DNPMessageHeaderInternal.class),
                anyString(), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.error(new RuntimeException()));

        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException(new HashMap<>(), 503)));

        dnpErrorProcessorRx.processMessage(mpfIntermediateMessage).test().awaitCount(1).assertNoErrors()
                .assertValue(val -> "app-name:decider-service:v1".equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE.equals(((Message) val.get(0)).getMessageType()));

        Mockito.verify(errorMessageHandlerRx, times(4))
                .processMessage(any(), any());
        Mockito.verify(mpfs3Helper, times(1))
                .saveMPFMessageToS3(anyString(), any(DNPMessageHeaderInternal.class), anyString(), anyLong(),
                        any(MPFS3Client.class));
        Mockito.verify(mpfs3Helper, times(1))
                .getMPFMessageFromS3(anyString(), any(DNPMessageHeaderInternal.class), anyLong(),
                        any(MPFS3Client.class));
            dnpErrorProcessorRx.processMessage(errorMpfIntermediateMessage).blockingGet();
            fail();
        } catch (Exception e) {
            Mockito.verify(errorMessageHandlerRx, times(4))
                    .processMessage(any(), any());
            Mockito.verify(mpfs3Helper, atLeast(2))
                    .getMPFMessageFromS3(anyString(), any(DNPMessageHeaderInternal.class), anyLong(),
                            any(MPFS3Client.class));
            try{
                PowerMockito.verifyPrivate(dnpErrorProcessorRx, atLeastOnce())
                        .invoke("getMessageWithUpdatedHistory", any(), any(Message.class), any(Message.class),
                                any(DNPMessageHeaderInternal.class));
                PowerMockito.verifyPrivate(dnpErrorProcessorRx, never())
                        .invoke("updateS3FileForOutgoingRequests", any(), any(), any(TLDeciderReturnV2.class));
            } catch (Exception err){
                Assert.fail("Failed to verify private method invocations. Error: " + err);
            }
        }
    }

    @Test
    public void permanentExceptionFailureTest() {
        Mockito.when(errorMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MessageProcessException("PERMANENT_ERROR_MESSAGE", new HashMap<>())));
        when(mpfs3Helper.getMPFMessageFromS3(anyString(),
                any(DNPMessageHeaderInternal.class), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(message)))
                .thenReturn(Single.just(Json.encode(parentMessage)));
        dnpErrorProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> "app-name:decider-service:v1".equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE.equals(((Message) val.get(0)).getMessageType()))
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
        when(mpfs3Helper.getMPFMessageFromS3(anyString(),
                any(DNPMessageHeaderInternal.class), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(message)))
                .thenReturn(Single.just(Json.encode(parentMessage)));
        dnpErrorProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> "app-name:decider-service:v1".equals(((Message) val.get(0)).getMessageService()))
                .assertValue(val -> MPF_DECIDER_ERROR_MESSAGE.equals(((Message) val.get(0)).getMessageType()))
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
