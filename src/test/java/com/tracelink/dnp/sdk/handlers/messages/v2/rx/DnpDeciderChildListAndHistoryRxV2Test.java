/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.MessageHistoryEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.MessageS3Detail;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageChildResponseDetails;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MessagePayload;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils;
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
import org.mockito.Captor;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.AUTHZ_TOKEN_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@RunWith(PowerMockRunner.class)
@PrepareForTest({
        JsonSchemaManager.class, MPFS3Helper.class, DnpBaseMessageProcessorV2.class, MPFErrorHandlingUtil.class,
        DnpDeciderProcessorRxV2.class
})
public class DnpDeciderChildListAndHistoryRxV2Test extends MPFTestBaseHelper {
    private volatile TLDeciderMessageHandlerRxV2<SingleMessage<TLObject>> deciderMessageHandlerRx;
    private volatile DnpDeciderProcessorRxV2 dnpDeciderProcessorRx;
    EventHeaders eventHeaders;
    private Message message;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private static MPFS3Helper mpfs3Helper;
    ContextLogger logger;

    @Captor
    ArgumentCaptor<SingleMessage<TLObject>> singleMessage = ArgumentCaptor.forClass(SingleMessage.class);

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DnpDeciderChildListAndHistoryRxV2Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DnpDeciderChildListAndHistoryRxV2Test.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        ClassLoader classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV1.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);
        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();
        init();
    }


    public void init() {
        super.init();
        deciderMessageHandlerRx = PowerMockito.mock(Decider.class);
        DnpContextRx context = mock(DnpContextRx.class);
        logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        Headers headers = mock(Headers.class);
        eventHeaders = mock(EventHeadersImpl.class);
        MessageHeaders messageHeaders = mock(MessageHeaders.class);
        Mockito.when(context.headers()).thenReturn(headers);
        Mockito.when(context.headers().event()).thenReturn(eventHeaders);
        Mockito.when(context.headers().message()).thenReturn(messageHeaders);
        Mockito.when(context.headers().event().ownerId()).thenReturn(OWNER_ID);
        message = MPFBaseUtil.createMockDeciderMessage(logger);
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);
        Mockito.when(messageHeaders.messageType()).thenReturn(message.getMessageType());
        PowerMockito.mockStatic(MPFErrorHandlingUtil.class);
        PowerMockito.when(MPFErrorHandlingUtil.handleRequestError(any(MPFIntermediateMessageV2.class), anyBoolean(),
                        any(Throwable.class)))
                .thenAnswer((Answer<Single<List<MPFPayloadBase>>>) invocationOnMock -> {
                    Object[] args = invocationOnMock.getArguments();
                    return Single.error((Throwable) args[2]);
                });
        when(MPFErrorHandlingUtil.mpfRetryFunctionV2(any(ContextLogger.class))).thenCallRealMethod();
        when(MPFErrorHandlingUtil.shouldFailImmediately(any(Throwable.class))).thenCallRealMethod();

        Message responseMessage = MPFBaseUtil.createMockDeciderResponseMessage(logger);

        mpfs3Helper = mock(MPFS3Helper.class);
        try {
            whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3Helper);
        } catch (Exception e) {
            Assert.fail("MPFS3Helper initialization failed: " + Arrays.toString(e.getStackTrace()));
        }

        when(mpfs3Helper.saveMPFMessageToS3(ArgumentMatchers.contains(message.getMessageProcessingId()), anyString(),
                anyString(), ArgumentMatchers.same(message.getMessageProcessingId()), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(message.getMessageProcessingId()));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(message.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(message)));
        when(mpfs3Helper.getAndDecodeS3File(anyString(), anyLong(), anyString(), anyString(),
                any(MPFS3Client.class), any(ContextLogger.class))).thenCallRealMethod();

        when(mpfs3Helper.saveMPFMessageToS3(ArgumentMatchers.same(responseMessage.getMessageProcessingId()),
                anyString(), anyString(), anyString(), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(responseMessage.getMessageProcessingId()));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(responseMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(responseMessage)));

        Vertx vertx = mock(Vertx.class);
        JsonObject moduleConfig = mock(JsonObject.class);
        DnpMessageProcessorV2Builder messageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(deciderMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(deciderMessageHandlerRx));
        dnpDeciderProcessorRx = new DnpDeciderProcessorRxV2(messageProcessorBuilder);
        dnpDeciderProcessorRx = PowerMockito.spy(dnpDeciderProcessorRx);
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

    @Test
    public void deciderUpdateChildListForActivityTest() throws Exception {
        when(eventHeaders.ownerId()).thenReturn(OWNER_ID_2);
        when(eventHeaders.contextualOwner()).thenReturn(OWNER_ID_2);
        when(((CoreHeadersImpl) eventHeaders).getAuthZToken()).thenReturn(AUTHZ_TOKEN_2);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));
        returnSuccess.withContextVariable("CVKey1", "CVValue1");
        returnSuccess.withContextVariable("CVKey2", "CVValue2");

        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> ownerIds = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), ownerIds.capture(), anyString(),
                ArgumentMatchers.same(message.getMessageProcessingId()), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(message.getMessageProcessingId()));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(messages -> ((Message) messages.get(0)).getContextVariables().isEmpty())
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContext()
                        .getAuthzToken().equals(AUTHZ_TOKEN_2))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContextualOwner()
                        .equals(OWNER_ID_2))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContext()
                        .getOwnerId().equals(OWNER_ID_2));

        verify(deciderMessageHandlerRx, times(1)).processMessage(any(DnpContextRx.class),
                singleMessage.capture());
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("updateS3FileForOutgoingRequests", any(MPFIntermediateMessageV2.class), anyList(), any());
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);
        SingleMessage<TLObject> capturedSingleMessage = singleMessage.getValue();
        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertTrue(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(capturedMessage.getS3Details().getChildList().get(0).getMessageService(),
                MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        assertEquals(capturedMessage.getS3Details().getChildList().get(0).getMessageType(),
                MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        assertEquals(capturedSingleMessage.getContextVariables(), mpfIntermediateMessage.getMessage().getContextVariables());
        assertEquals(capturedSingleMessage.getContextVariables().size(), 2);
        assertEquals(capturedMessage.getContextVariables().size(), 2);
        assertEquals(capturedMessage.getContextVariables().get("CVKey1"), "CVValue1");
        assertEquals(capturedMessage.getContextVariables().get("CVKey2"), "CVValue2");
        assertEquals(ownerIds.getValue(), OWNER_ID);
    }

    @Test
    public void deciderUpdateChildListForActivityAndFactTest() throws Exception {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLFactMessageV2 factMessage = new TLFactMessageV2();
        factMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        factMessage.setPayload(new MessagePayload());
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setFactList(List.of(factMessage));
        returnSuccess.setRequestList(List.of(requestMessage));
        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), anyString(), anyString(),
                ArgumentMatchers.same(message.getMessageProcessingId()), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(message.getMessageProcessingId()));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("updateS3FileForOutgoingRequests", any(MPFIntermediateMessageV2.class),
                        anyList(), any());
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);
        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getMessageType(),
                MPFBaseUtil.FACT_MESSAGE_TYPE);
    }

    @Test
    public void deciderUpdateChildListForDeciderAndFactTest() throws Exception {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLFactMessageV2 factMessage = new TLFactMessageV2();
        factMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        factMessage.setPayload(new MessagePayload());
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setFactList(List.of(factMessage));
        returnSuccess.setRequestList(List.of(requestMessage));
        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), anyString(), anyString(),
                ArgumentMatchers.same(message.getMessageProcessingId()), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(message.getMessageProcessingId()));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("updateS3FileForOutgoingRequests", any(MPFIntermediateMessageV2.class), anyList(), any());
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);

        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getMessageType(),
                MPFBaseUtil.FACT_MESSAGE_TYPE);
    }

    @Test
    public void deciderUpdateChildListForDeciderAndTimerTest() throws Exception {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLTimerMessageV2 timerMessage = new TLTimerMessageV2();
        timerMessage.setTimerName("TimerCreateTest");
        timerMessage.setMsUntilExecute(2000);
        timerMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        timerMessage.setPayload(new MessagePayload());
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setTimerList(List.of(timerMessage));
        returnSuccess.setRequestList(List.of(requestMessage));
        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), anyString(), anyString(),
                ArgumentMatchers.same(message.getMessageProcessingId()), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(message.getMessageProcessingId()));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("updateS3FileForOutgoingRequests", any(MPFIntermediateMessageV2.class), anyList(), any());
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);
        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getMessageType(),
                MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V2_TYPE);
    }

    @Test
    public void deciderUpdateChildListForDeciderAndTimerTest2() throws Exception {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLTimerMessageV2 timerMessage = new TLTimerMessageV2();
        timerMessage.setTimerName("TimerCreateTest");
        timerMessage.setMsUntilExecute(2000);
        timerMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        timerMessage.setPayload(new MessagePayload());
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setTimerList(List.of(timerMessage));
        returnSuccess.setRequestList(List.of(requestMessage));
        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), anyString(), anyString(),
                ArgumentMatchers.same(message.getMessageProcessingId()), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(message.getMessageProcessingId()));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("updateS3FileForOutgoingRequests", any(MPFIntermediateMessageV2.class), anyList(), any());
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);
        assertTrue(capturedMessage.getS3Details().getChildList().isEmpty());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(0, capturedMessage.getS3Details().getChildList().size());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getMessageType(),
                MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V2_TYPE);
    }


    @Test
    public void deciderUpdateChildListForDeciderResponseAndFactTest() throws Exception {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLFactMessageV2 factMessage = new TLFactMessageV2();
        factMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        factMessage.setPayload(new MessagePayload());
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setFactList(List.of(factMessage));
        returnSuccess.setRequestList(List.of(requestMessage));
        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), anyString(), anyString(),
                ArgumentMatchers.same(message.getMessageProcessingId()), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(message.getMessageProcessingId()));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("updateS3FileForOutgoingRequests", any(MPFIntermediateMessageV2.class), anyList(), any());
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertTrue(capturedMessage.getS3Details().getChildList().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(0, capturedMessage.getS3Details().getChildList().size());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getMessageType(),
                MPFBaseUtil.FACT_MESSAGE_TYPE);
    }

    @Test
    public void emptyChildListTest() throws Exception {
        TLDeciderReturnV2 returnSuccess = MPFBaseUtil.createMockReturnWithDeciderResponse();
        Message activityRequestMessage = MPFBaseUtil.createMockActivityMessage(logger);
        Message activityResponseMessage = MPFBaseUtil.createMockActivityResponseMessage(logger,
                activityRequestMessage.getMessageProcessingId());
        mpfIntermediateMessage = new MPFIntermediateMessageV2(activityResponseMessage, contextReqs);
        Message parentDeciderMessage = MPFBaseUtil.createMockDeciderMessage(logger).withS3Details(
                new MessageS3Detail().withChildList(Collections.emptyList()));
        parentDeciderMessage.setMessageProcessingId("id");
        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), anyString(), anyString(), anyString(), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(parentDeciderMessage.getMessageProcessingId()));
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), anyString(), anyLong(), any(MPFS3Client.class),
                any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage)));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
        Mockito.verify(mpfs3Helper, times(0)).saveMPFMessageToS3(anyString(), anyString(),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("moveActivityFromChildListToHistory", any(), any());
    }

    @Test
    public void deciderErrorInUpdatingChildListTest() throws Exception {
        when(mpfs3Helper.saveMPFMessageToS3(ArgumentMatchers.contains(message.getMessageProcessingId()), anyString(),
                anyString(),
                ArgumentMatchers.same(message.getMessageProcessingId()), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.error(new Exception("Failed to save message to S3")));
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertError(err -> err.getMessage().equals("Failed to save message to S3"));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("updateS3FileForOutgoingRequests", any(MPFIntermediateMessageV2.class), anyList(), any());
    }

    @Test
    public void deciderErrorInS3ReadTest() throws Exception {
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(message.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.error(new Exception("Failed to read message from s3")));

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertError(err -> err.getMessage().equals("Failed to read message from s3"));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("updateS3FileForOutgoingRequests", any(MPFIntermediateMessageV2.class), anyList(), any());
    }

    @Test
    public void deciderActivityResponseTest() throws Exception {
        TLDeciderReturnV2 returnSuccess = MPFBaseUtil.createMockReturnWithDeciderResponse();
        Message activityRequestMessage = MPFBaseUtil.createMockActivityMessage(logger);
        Message activityResponseMessage = MPFBaseUtil.createMockActivityResponseMessage(logger,
                activityRequestMessage.getMessageProcessingId());
        mpfIntermediateMessage = new MPFIntermediateMessageV2(activityResponseMessage, contextReqs);
        MessageChildListEntry activityRequestEntry = MessageChildListEntry.convertToChildListEntry(
                activityRequestMessage);
        Message parentDeciderMessage = MPFBaseUtil.createMockDeciderMessage(logger).withS3Details(
                new MessageS3Detail().withChildList(new ArrayList<>(List.of(activityRequestEntry))));
        parentDeciderMessage.setMessageProcessingId("id");
        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> ownerIds = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), ownerIds.capture(),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(parentDeciderMessage.getMessageProcessingId()));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(parentDeciderMessage.getMessageProcessingId()),
                ownerIds.capture(), anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage)));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);
        Mockito.verify(mpfs3Helper, times(1)).saveMPFMessageToS3(anyString(), anyString(),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("moveActivityFromChildListToHistory", any(), any());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertTrue(capturedMessage.getS3Details().getChildList().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(0, capturedMessage.getS3Details().getChildList().size());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getMessageClass(), MPFMessageClass.ACTIVITY_REQUEST);
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getResponse().getMessageClass(), MPFMessageClass.ACTIVITY_RESPONSE);
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getMessageProcessingId(),
                activityRequestMessage.getMessageProcessingId());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getResponse().getMessageProcessingId(),
                activityResponseMessage.getMessageProcessingId());
        assertEquals(capturedMessage.getMessageProcessingId(), parentDeciderMessage.getMessageProcessingId());
        assertTrue(ownerIds.getAllValues().stream().allMatch(ownerId -> ownerId.equals(OWNER_ID)));
    }

    @Test
    public void deciderResponseFromDeciderTest() throws Exception {
        Message subDeciderRequestMessage = MPFBaseUtil.createMockDeciderMessage(logger);
        subDeciderRequestMessage.setMessageProcessingId("grand-child-id");
        List<MessageStackEntry> subDeciderStack = subDeciderRequestMessage.getStack();
        subDeciderStack.add(new MessageStackEntry().withMessageType("MT_1")
                .withMessageProcessingId("child-id").withMessageService("MS_1"));
        Message subDeciderResponseMessage = MPFBaseUtil.createMockDeciderResponseMessage(logger);
        subDeciderResponseMessage.setMessageProcessingId("grand-child-id");
        subDeciderResponseMessage.setStack(subDeciderStack);

        Message deciderRequestMessage = MPFBaseUtil.createMockDeciderMessage(logger)
                .withS3Details(new MessageS3Detail().withHistory(new ArrayList(List.of(MessageHistoryEntry
                        .convertToHistoryEntry(MessageChildListEntry.convertToChildListEntry(subDeciderRequestMessage))
                        .withResponse(MessageChildResponseDetails
                                .convertToMessageResponseDetail(subDeciderResponseMessage))))));
        Message deciderResponseMessage = MPFBaseUtil.createMockDeciderResponseMessage(logger);
        deciderRequestMessage.setMessageProcessingId("child-id");
        mpfIntermediateMessage = new MPFIntermediateMessageV2(deciderResponseMessage, contextReqs);
        Message parentDeciderMessage = MPFBaseUtil.createMockDeciderMessage(logger).withS3Details(
                new MessageS3Detail().withChildList(new ArrayList<>(List.of(MessageChildListEntry
                        .convertToChildListEntry(deciderRequestMessage.withContextVariables(new HashMap<>()))))));
        parentDeciderMessage.setMessageProcessingId("parent-id");
        parentDeciderMessage.getContextVariables().put("ParentKey", "ParentValue");
        TLDeciderReturnV2 returnSuccess = MPFBaseUtil.createMockReturnWithDeciderResponse();

        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(parentDeciderMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(subDeciderRequestMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(subDeciderResponseMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(deciderRequestMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(deciderRequestMessage)));
        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(any(), anyString(), anyString(), anyString(), anyLong(),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(parentDeciderMessage.getMessageProcessingId()));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();

        Mockito.verify(mpfs3Helper, times(1)).saveMPFMessageToS3(updatedMessage.capture(),
                anyString(), anyString(), anyString(), anyLong(), any(MPFS3Client.class));
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);

        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("getMessageWithUpdatedHistory", any(), any(Message.class), any(Message.class));
        assertEquals(capturedMessage.getMessageProcessingId(), parentDeciderMessage.getMessageProcessingId());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getMessageClass(), MPFMessageClass.DECIDER_REQUEST);
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getMessageProcessingId(),
                deciderRequestMessage.getMessageProcessingId());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getResponse().getMessageClass(),
                MPFMessageClass.DECIDER_RESPONSE);
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getResponse().getMessageProcessingId(),
                deciderRequestMessage.getMessageProcessingId());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getResponse().getContextVariables(),
                parentDeciderMessage.getContextVariables());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getContextVariables().size(), 0);
        List<MessageHistoryEntry> childHistory =
                capturedMessage.getS3Details().getHistory().get(0).getChildHistoryList();
        assertEquals(childHistory.size(), 1);
        assertEquals(childHistory.get(0).getContextVariables().size(), 0);
        assertEquals(childHistory.get(0).getResponse().getContextVariables().size(), 0);
    }

    @Test
    public void deciderResponseFromDeciderWithChildReadErrorTest() throws Exception {
        Message deciderRequestMessage = MPFBaseUtil.createMockDeciderMessage(logger);
        Message deciderResponseMessage = MPFBaseUtil.createMockDeciderResponseMessage(logger);
        deciderRequestMessage.setMessageProcessingId("child-id");
        mpfIntermediateMessage = new MPFIntermediateMessageV2(deciderResponseMessage, contextReqs);
        Map<String, String> contextVariables = new HashMap<>();
        contextVariables.put("Key1", "Value1");
        contextVariables.put("Key2", "Value2");
        Message parentDeciderMessage = (Message) MPFBaseUtil.createMockDeciderMessage(logger).withS3Details(
                        new MessageS3Detail().withChildList(new ArrayList<>(List.of(MessageChildListEntry
                                .convertToChildListEntry(deciderRequestMessage)))))
                .withContextVariables(contextVariables);
        parentDeciderMessage.setMessageProcessingId("parent-id");
        TLDeciderReturnV2 returnSuccess = MPFBaseUtil.createMockReturnWithDeciderResponse();
        ArgumentCaptor<SingleMessage<TLObject>> updatedSingleMessage = ArgumentCaptor.forClass(SingleMessage.class);

        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(parentDeciderMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(deciderResponseMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.error(new Exception("Failed to read child s3 message from S3.")));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();

        Mockito.verify(mpfs3Helper, times(0)).saveMPFMessageToS3(anyString(), anyString(),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class));

        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("getMessageWithUpdatedHistoryAndContextVariables", any());
        verify(deciderMessageHandlerRx, times(1))
                .processMessage(any(DnpContextRx.class), updatedSingleMessage.capture());
        assertEquals(updatedSingleMessage.getValue().getContextVariables(), contextVariables);
    }

}

