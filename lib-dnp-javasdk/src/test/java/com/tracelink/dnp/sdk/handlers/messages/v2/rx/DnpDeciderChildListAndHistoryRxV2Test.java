/*
 * Copyright (C) 2023. TraceLink Inc.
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
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv1.MessageServiceManagerTimerMessagePayloadV1;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.models.GenericTLObject;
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
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.tuple.Pair;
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
import org.testcontainers.shaded.org.apache.commons.lang.StringUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.AUTHZ_TOKEN_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE_ONE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.VERSION_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockActivityMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockNotificationMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeSubmitTimerPayload;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V2_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils.decodeMessageStack;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@RunWith(PowerMockRunner.class)
@PrepareForTest({
        JsonSchemaManager.class, DnpBaseMessageProcessorV2.class, MPFErrorHandlingUtil.class,
        DnpDeciderProcessorRxV2.class
})
public class DnpDeciderChildListAndHistoryRxV2Test extends MPFTestBaseHelper {
    private volatile TLDeciderMessageHandlerRxV2<SingleMessage<TLObject>> deciderMessageHandlerRx;
    private volatile DnpDeciderProcessorRxV2 dnpDeciderProcessorRx;
    EventHeaders eventHeaders;
    private Message message;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private MPFIntermediateMessageV2 responseMpfIntermediateMessage;
    private Message parentDeciderMessage;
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

        Message responseMessage = MPFBaseUtil.createMockDeciderResponseMessage(logger);
        responseMpfIntermediateMessage = new MPFIntermediateMessageV2(responseMessage, contextReqs);
        parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(context.log(), responseMessage, false);

        Mockito.when(messageHeaders.messageType()).thenReturn(message.getMessageType());
        PowerMockito.mockStatic(MPFErrorHandlingUtil.class);
        PowerMockito.when(MPFErrorHandlingUtil.handleMessageError(any(MPFIntermediateMessageV2.class), anyList(),
                        anyBoolean(), any(Throwable.class), any(MPFS3Helper.class), any(MPFS3Client.class)))
                .thenAnswer((Answer<Single<List<MPFPayloadBase>>>) invocationOnMock -> {
                    Object[] args = invocationOnMock.getArguments();
                    return Single.error((Throwable) args[3]);
                });
        when(MPFErrorHandlingUtil.mpfRetryFunctionV2(any(ContextLogger.class))).thenCallRealMethod();
        when(MPFErrorHandlingUtil.shouldFailImmediately(any(Throwable.class))).thenCallRealMethod();

        try {
            PowerMockito.doCallRealMethod().when(MPFErrorHandlingUtil.class, "validateSubmitMessageTimerRequest",
                    anyString(), anyString(), any(TLObject.class), anyLong());
        } catch (Exception e) {
            Assert.fail("MPFErrorHandlingUtil.validateSubmitMessageTimerRequest mocking failed");
        }

        mpfs3Helper = mock(MPFS3Helper.class);
        try {
            whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3Helper);
        } catch (Exception e) {
            Assert.fail("MPFS3Helper initialization failed: " + Arrays.toString(e.getStackTrace()));
        }

        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(message.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(message)));

        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(responseMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(responseMessage)));

        when(mpfs3Helper.getMPFMessageFromS3(eq(parentDeciderMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), nullable(String.class), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(parentDeciderMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(eq(parentDeciderMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(parentDeciderMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(eq(parentDeciderMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage)));

        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), any(HeadersInternalRequestHeaderV2.class),
                anyBoolean(), any(MPFS3Client.class), any(ContextLogger.class))).thenCallRealMethod();
        when(mpfs3Helper.getAndDecodeS3File(anyString(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenCallRealMethod();

        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), any(HashMap.class), anyString(), anyString(),
                anyString(), anyBoolean(), any(MPFS3Client.class)))
                .thenAnswer(invocation -> Single.just(Json.encode(invocation.getArgument(1))));
        Mockito.when(mpfs3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), any(GenericTLObject.class),
                        anyString(), any(MPFS3Client.class)))
                .thenAnswer(invocation -> Single.just(io.vertx.core.json.Json.encode(invocation.getArgument(1))));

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
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));
        returnSuccess.withContextVariable("CVKey1", "CVValue1");
        returnSuccess.withContextVariable("CVKey2", "CVValue2");

        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), ArgumentMatchers.eq(message.getS3MessageKey()),
                any(MPFS3Client.class))).thenReturn(Single.just(Pair.of(message.getS3MessageKey(), VERSION_ID)));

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
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false));
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);
        SingleMessage<TLObject> capturedSingleMessage = singleMessage.getValue();
        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertTrue(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(capturedMessage.getS3Details().getChildList().get(0).getMessageService(),
                ACTIVITY_MESSAGE_SERVICE);
        assertEquals(capturedMessage.getS3Details().getChildList().get(0).getMessageType(),
                ACTIVITY_MESSAGE_TYPE);
        assertEquals(capturedSingleMessage.getContextVariables(), mpfIntermediateMessage.getMessage().getContextVariables());
        assertEquals(capturedSingleMessage.getContextVariables().size(), 2);
        assertEquals(capturedMessage.getContextVariables().size(), 2);
        assertEquals(capturedMessage.getContextVariables().get("CVKey1"), "CVValue1");
        assertEquals(capturedMessage.getContextVariables().get("CVKey2"), "CVValue2");
    }

    @Test
    public void reprocessedDeciderUpdateChildListForActivityTest() throws Exception {
        when(eventHeaders.ownerId()).thenReturn(OWNER_ID_2);
        when(eventHeaders.contextualOwner()).thenReturn(OWNER_ID_2);
        when(((CoreHeadersImpl) eventHeaders).getAuthZToken()).thenReturn(AUTHZ_TOKEN_2);

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));
        returnSuccess.withContextVariable("CVKey1", "CVValue1");
        returnSuccess.withContextVariable("CVKey2", "CVValue2");

        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), ArgumentMatchers.eq(message.getS3MessageKey()),
                any(MPFS3Client.class))).thenReturn(Single.just(Pair.of(message.getS3MessageKey(), VERSION_ID)));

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
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false));
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);
        SingleMessage<TLObject> capturedSingleMessage = singleMessage.getValue();
        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertTrue(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(capturedMessage.getS3Details().getChildList().get(0).getMessageService(),
                ACTIVITY_MESSAGE_SERVICE);
        assertEquals(capturedMessage.getS3Details().getChildList().get(0).getMessageType(),
                ACTIVITY_MESSAGE_TYPE);
        assertEquals(capturedSingleMessage.getContextVariables(), mpfIntermediateMessage.getMessage().getContextVariables());
        assertEquals(capturedSingleMessage.getContextVariables().size(), 2);
        assertEquals(capturedMessage.getContextVariables().size(), 2);
        assertEquals(capturedMessage.getContextVariables().get("CVKey1"), "CVValue1");
        assertEquals(capturedMessage.getContextVariables().get("CVKey2"), "CVValue2");
    }

    @Test
    public void deciderUpdateChildListWithPresignedUrlsTest() throws Exception {
        PresignedUrlTestClass originalPayload =
                MPFBaseUtil.createMockTlObjectWithPresignedUrls("originalPresignedUrlValueToUpdate");
        String updatedPayload = com.tracelink.dnp.utils.parser.Json
                .encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location")).get();
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(originalPayload))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(originalPayload))
                .withTimer(new TLTimerMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withTimerName("testPresignedUrlTimer1")
                        .withMsUntilExecute(1000)
                        .withRecurInterval(1)
                        .withRecurIntervalType(TimeUnit.DAYS)
                        .withPayload(originalPayload))
                .withTimer(new TLTimerMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withTimerName("testPresignedUrlTimer2")
                        .withMsUntilExecute(1000)
                        .withPayload(originalPayload));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), ArgumentMatchers.eq(message.getS3MessageKey()),
                any(MPFS3Client.class))).thenReturn(Single.just(Pair.of(message.getS3MessageKey(), VERSION_ID)));

        PowerMockito.when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), any(GenericTLObject.class),
                anyString(), anyString(), anyString(), anyBoolean(), any(MPFS3Client.class)))
                .thenReturn(Single.just(updatedPayload));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> ((Message) value.get(0)).getPayload().equals(updatedPayload))
                .assertValue(value -> ((Message) value.get(1)).getPayload().equals(updatedPayload))
                .assertValue(value -> Json.decodeValue(((Message) value.get(2)).getPayload(),
                        MessageServiceManagerTimerMessagePayloadV1.class).getData().getPayload().equals(updatedPayload))
                .assertValue(value -> Json.decodeValue(((Message) value.get(3)).getPayload(),
                        MessageServiceManagerTimerMessagePayloadV1.class).getData().getPayload().equals(updatedPayload));

        verify(mpfs3Helper, times(4)).copyPresignedUrlsToMPFS3Location(anyList(), any(GenericTLObject.class),
                anyString(), anyString(), anyString(), anyBoolean(), any(MPFS3Client.class));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("updateS3FileForOutgoingRequests", ArgumentMatchers.eq(message.getS3MessageKey()),
                        any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false));
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);
        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(3, capturedMessage.getS3Details().getHistory().size());
        assertEquals(capturedMessage.getS3Details().getChildList().get(0).getPayload(), updatedPayload);
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getPayload(), updatedPayload);
        assertEquals(Json.decodeValue(capturedMessage.getS3Details().getHistory().get(1).getPayload(),
                MessageServiceManagerTimerMessagePayloadV1.class).getData().getPayload(), updatedPayload);
        assertEquals(Json.decodeValue(capturedMessage.getS3Details().getHistory().get(2).getPayload(),
                MessageServiceManagerTimerMessagePayloadV1.class).getData().getPayload(), updatedPayload);
    }

    @Test
    public void deciderUpdateChildListForActivityTest_upstreamLegacyMessage() throws Exception {
        Message legacyMessage = MPFBaseUtil.createMockLegacyMessage(message);
        MPFIntermediateMessageV2 legacyIntermediateMessage = new MPFIntermediateMessageV2(legacyMessage, contextReqs);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                .withContextVariable("CVKey1", "CVValue1")
                .withContextVariable("CVKey2", "CVValue2");

        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(),
                ArgumentMatchers.eq(legacyMessage.determineS3MessageKey()), any(MPFS3Client.class)))
                .thenReturn(Single.just(Pair.of(legacyMessage.determineS3MessageKey(), VERSION_ID)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(legacyMessage.determineS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(legacyMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(legacyMessage.determineS3MessageKey()), isNull(),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(legacyMessage)));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(legacyIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(messages -> ((Message) messages.get(0)).getContextVariables().isEmpty());

        verify(deciderMessageHandlerRx, times(1)).processMessage(any(DnpContextRx.class),
                singleMessage.capture());
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false));
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);
        SingleMessage<TLObject> capturedSingleMessage = singleMessage.getValue();
        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertTrue(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(capturedMessage.getS3Details().getChildList().get(0).getMessageService(),
                ACTIVITY_MESSAGE_SERVICE);
        assertEquals(capturedMessage.getS3Details().getChildList().get(0).getMessageType(),
                ACTIVITY_MESSAGE_TYPE);
        assertEquals(capturedSingleMessage.getContextVariables(), legacyIntermediateMessage.getMessage().getContextVariables());
        assertEquals(capturedSingleMessage.getContextVariables().size(), 2);
        assertEquals(capturedMessage.getContextVariables().size(), 2);
        assertEquals(capturedMessage.getContextVariables().get("CVKey1"), "CVValue1");
        assertEquals(capturedMessage.getContextVariables().get("CVKey2"), "CVValue2");
    }

    @Test
    public void deciderUpdateChildListForActivityAndFactTest() throws Exception {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload()))
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), ArgumentMatchers.eq(message.getS3MessageKey()),
                any(MPFS3Client.class))).thenReturn(Single.just(Pair.of(message.getS3MessageKey(), VERSION_ID)));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(val -> ((Message) val.get(1)).getStack().get(0).getS3VersionId().equals(VERSION_ID));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false));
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
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload()))
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), ArgumentMatchers.eq(message.getS3MessageKey()),
                any(MPFS3Client.class))).thenReturn(Single.just(Pair.of(message.getS3MessageKey(), VERSION_ID)));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false));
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
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withTimer(new TLTimerMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload())
                        .withTimerName("TimerCreateTest")
                        .withMsUntilExecute(2000))
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), ArgumentMatchers.eq(message.getS3MessageKey()),
                any(MPFS3Client.class))).thenReturn(Single.just(Pair.of(message.getS3MessageKey(), VERSION_ID)));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false));
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);
        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getMessageType(),
                MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V2_TYPE);
    }

    @Test
    public void deciderUpdateChildListForDeciderAndTimerTest2() throws Exception {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withTimer(new TLTimerMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload())
                        .withTimerName("TimerCreateTest")
                        .withMsUntilExecute(2000))
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), ArgumentMatchers.eq(message.getS3MessageKey()),
                any(MPFS3Client.class))).thenReturn(Single.just(Pair.of(message.getS3MessageKey(), VERSION_ID)));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false));
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);
        assertTrue(capturedMessage.getS3Details().getChildList().isEmpty());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(0, capturedMessage.getS3Details().getChildList().size());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getMessageType(),
                MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V2_TYPE);
    }

    @Test
    public void deciderUpdateChildListForDeciderResponseAndFactTest() throws Exception {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload()))
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), ArgumentMatchers.eq(message.getS3MessageKey()),
                any(MPFS3Client.class))).thenReturn(Single.just(Pair.of(message.getS3MessageKey(), VERSION_ID)));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false));
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertTrue(capturedMessage.getS3Details().getChildList().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(0, capturedMessage.getS3Details().getChildList().size());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getMessageType(), FACT_MESSAGE_TYPE);
    }

    @Test
    public void deciderResponseSendRequestReprocessedMessageTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        String latestParentVersionId = "deciderResponseSendRequestTest-versionId";
        ArgumentCaptor<String> updatedMessageCaptor = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), eq(parentDeciderMessage.getS3MessageKey()),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(Pair.of(parentDeciderMessage.getS3MessageKey(), latestParentVersionId)));
        Message updatedParentDeciderMessage = parentDeciderMessage.clone();
        updatedParentDeciderMessage.getS3Details().getChildList()
                .add(MessageChildListEntry.convertToChildListEntry(createMockActivityMessage(logger)));
        when(mpfs3Helper.getMPFMessageFromS3(eq(parentDeciderMessage.getS3MessageKey()), any(MPFS3Client.class),
                any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage)))
                .thenReturn(Single.just(Json.encode(updatedParentDeciderMessage)));
        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageType(), DECIDER_RESPONSE_MESSAGE_TYPE))
                .assertValue(value -> ((Message) value.get(0)).getStack().get(1).getS3VersionId().equals(latestParentVersionId));
        Message updatedMessage = Json.decodeValue(updatedMessageCaptor.getValue(), Message.class);
        assertEquals(updatedMessage.getS3Details().getChildList().size(), 2);
    }

    @Test
    public void deciderResponseSendTimerRequestReprocessedMessageTest() {
        String contextVariableKey = "deciderResponseSendTimerRequestReprocessedMessageTest-cvKey";
        String contextVariableValue = "deciderResponseSendTimerRequestReprocessedMessageTest-cvVal";

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withTimer(new TLTimerMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withMsUntilExecute(1000)
                        .withTimerName("deciderResponseSendTimerRequestReprocessedMessageTest"))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                .withContextVariable(contextVariableKey, contextVariableValue);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        String latestParentVersionId = "deciderResponseSendTimerRequestReprocessedMessageTest-versionId";
        ArgumentCaptor<String> updatedMessageCaptor = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), eq(parentDeciderMessage.getS3MessageKey()),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(Pair.of(parentDeciderMessage.getS3MessageKey(), latestParentVersionId)));
        Message updatedParentDeciderMessage = parentDeciderMessage.clone();
        updatedParentDeciderMessage.getS3Details().getHistory()
                .add(MessageHistoryEntry.convertToHistoryEntry(MessageChildListEntry.convertToChildListEntry(
                        createMockNotificationMessage(logger, new MessagePayload()))));
        updatedParentDeciderMessage.getS3Details().getHistory()
                .add(MessageHistoryEntry.convertToHistoryEntry(MessageChildListEntry.convertToChildListEntry(
                        responseMpfIntermediateMessage.getMessage())));
        updatedParentDeciderMessage.getS3Details().getChildList().clear();
        when(mpfs3Helper.getMPFMessageFromS3(eq(parentDeciderMessage.getS3MessageKey()), any(MPFS3Client.class),
                any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(updatedParentDeciderMessage)));
        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Objects.isNull(((Message) value.get(0)).getMessageService()))
                .assertValue(value -> CollectionUtils.isEmpty(((Message) value.get(0)).getStack()))
                .assertValue(value -> ((Message) value.get(0)).getMessageType().equals(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V2_TYPE))
                .assertValue(value -> decodeMessageStack(decodeSubmitTimerPayload((Message) value.get(0)))
                        .get(0).getMessageService().equals(DECIDER_MESSAGE_SERVICE_ONE))
                .assertValue(value -> decodeMessageStack(decodeSubmitTimerPayload((Message) value.get(0)))
                        .get(1).getMessageService().equals(DECIDER_MESSAGE_SERVICE))
                .assertValue(value -> decodeMessageStack(decodeSubmitTimerPayload((Message) value.get(0))).size() == 2)
                .assertValue(value -> decodeMessageStack(decodeSubmitTimerPayload((Message) value.get(0)))
                        .get(1).getMessageType().equals(DECIDER_RESPONSE_MESSAGE_TYPE))
                .assertValue(value -> decodeMessageStack(decodeSubmitTimerPayload((Message) value.get(0)))
                        .get(1).getS3VersionId().equals(latestParentVersionId));
        List<Message> updatedMessages = updatedMessageCaptor.getAllValues().stream().map(encodedMessage ->
                Json.decodeValue(encodedMessage, Message.class)).collect(Collectors.toList());
        assertEquals(3, updatedMessages.size());
        assertEquals(1, updatedMessages.get(0).getS3Details().getHistory().size());
        assertEquals(parentDeciderMessage.getContextVariables().size(),
                updatedMessages.get(0).getContextVariables().size());
        assertEquals(2, updatedMessages.get(1).getS3Details().getHistory().size());
        assertEquals(1, updatedMessages.get(1).getContextVariables().size());
        assertEquals(contextVariableValue, updatedMessages.get(1).getContextVariables().get(contextVariableKey));
        assertEquals(3, updatedMessages.get(2).getS3Details().getHistory().size());
        assertEquals(latestParentVersionId, decodeMessageStack(decodeSubmitTimerPayload(updatedMessages.get(2).getS3Details().getHistory().get(2).getPayload()))
                        .get(1).getS3VersionId());
        assertEquals(1, updatedMessages.get(2).getContextVariables().size());
        assertEquals(contextVariableValue, updatedMessages.get(2).getContextVariables().get(contextVariableKey));
    }

    @Test
    public void deciderRequestSendResponseReprocessedMessageTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withPayload(new MessagePayload()))
                .withFact(new TLFactMessageV2()
                        .withPayload(new MessagePayload())
                        .withMessageType(FACT_MESSAGE_TYPE))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        String latestParentVersionId = "deciderRequestSendResponseReprocessedMessageTest-versionId";
        ArgumentCaptor<String> updatedMessageCaptor = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), eq(message.getS3MessageKey()),
                any(MPFS3Client.class)))
                .thenReturn(Single.just(Pair.of(message.getS3MessageKey(), latestParentVersionId)));
        Message updatedParentDeciderMessage = message.clone();
        updatedParentDeciderMessage.getS3Details().getHistory().add(MessageHistoryEntry.convertToHistoryEntry(
                MessageChildListEntry.convertToChildListEntry(createMockNotificationMessage(logger))));
        when(mpfs3Helper.getMPFMessageFromS3(eq(message.getS3MessageKey()), any(MPFS3Client.class),
                any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(message)))
                .thenReturn(Single.just(Json.encode(updatedParentDeciderMessage)));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageType(), FACT_MESSAGE_TYPE))
                .assertValue(value -> StringUtils.contains(((Message) value.get(1)).getMessageService(), DECIDER_MESSAGE_SERVICE_ONE))
                .assertValue(value -> StringUtils.contains(((Message) value.get(1)).getStack().get(0).getMessageService(), DECIDER_MESSAGE_SERVICE_ONE))
                .assertValue(value -> ((Message) value.get(1)).getStack().size() == 1)
                .assertValue(value -> StringUtils.contains(((Message) value.get(1)).getStack().get(0).getMessageType(), DECIDER_MESSAGE_TYPE))
                .assertValue(value -> ((Message) value.get(1)).getStack().get(0).getS3VersionId().equals(VERSION_ID));
        Message updatedMessage = Json.decodeValue(updatedMessageCaptor.getValue(), Message.class);
        assertEquals(updatedMessage.getS3Details().getHistory().size(), 2);
    }

    @Test
    public void emptyChildListTest() throws Exception {
        TLDeciderReturnV2 returnSuccess = MPFBaseUtil.createMockReturnWithDeciderResponse();
        Message activityRequestMessage = MPFBaseUtil.createMockActivityMessage(logger);
        Message activityResponseMessage = MPFBaseUtil.createMockActivityResponseMessage(logger,
                activityRequestMessage.getMessageProcessingId());
        mpfIntermediateMessage = new MPFIntermediateMessageV2(activityResponseMessage, contextReqs);
        Message parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(logger, activityRequestMessage, false)
                .withS3Details(new MessageS3Detail().withChildList(Collections.emptyList()));

        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), anyString(), anyLong(), anyString(),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), anyString(), anyString(), anyLong(),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage)));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
        Mockito.verify(mpfs3Helper, never()).saveMPFMessageToS3(anyString(), anyString(), any(MPFS3Client.class));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("moveActivityFromChildListToHistory", any(), any());
    }

    @Test
    public void deciderErrorInUpdatingChildListTest() throws Exception {
        when(mpfs3Helper.saveMPFMessageToS3(ArgumentMatchers.contains(message.getMessageProcessingId()),
                ArgumentMatchers.eq(message.getS3MessageKey()), any(MPFS3Client.class)))
                .thenReturn(Single.error(new Exception("Failed to save message to S3")));
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertError(err -> err.getMessage().equals("Failed to save message to S3"));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false));
    }

    @Test
    public void deciderErrorInS3ReadTest() throws Exception {
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(message.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.error(new Exception("Failed to read message from s3")));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(message.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.error(new Exception("Failed to read message from s3")));

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertError(err -> err.getMessage().equals("Failed to read message from s3"));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false));
    }

    @Test
    public void deciderActivityResponseTest() throws Exception {
        TLDeciderReturnV2 returnSuccess = MPFBaseUtil.createMockReturnWithDeciderResponse();
        Message activityRequestMessage = MPFBaseUtil.createMockActivityMessage(logger);
        Message activityResponseMessage = MPFBaseUtil.createMockActivityResponseMessage(logger,
                activityRequestMessage.getMessageProcessingId());
        mpfIntermediateMessage = new MPFIntermediateMessageV2(activityResponseMessage, contextReqs);
        Message parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(logger, activityRequestMessage, false);

        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> ownerIds = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), anyString(), any(MPFS3Client.class)))
                .thenReturn(Single.just(Pair.of(parentDeciderMessage.getS3MessageKey(), VERSION_ID)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(parentDeciderMessage.getMessageProcessingId()),
                ownerIds.capture(), anyString(), anyLong(), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(parentDeciderMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(parentDeciderMessage.getMessageProcessingId()),
                ownerIds.capture(), anyString(), anyLong(), anyString(), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(parentDeciderMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(parentDeciderMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage)));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);
        Mockito.verify(mpfs3Helper, times(1)).saveMPFMessageToS3(anyString(), anyString(), any(MPFS3Client.class));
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
    public void deciderActivityResponseTest_downstreamLegacyMessage() throws Exception {
        TLDeciderReturnV2 returnSuccess = MPFBaseUtil.createMockReturnWithDeciderResponse();
        Message activityRequestMessage = MPFBaseUtil.createMockLegacyMessage(MPFBaseUtil
                .createMockActivityMessage(logger));
        Message activityResponseMessage = MPFBaseUtil.createMockLegacyMessage(MPFBaseUtil
                .createMockActivityResponseMessage(logger, activityRequestMessage.getMessageProcessingId()));
        mpfIntermediateMessage = new MPFIntermediateMessageV2(activityResponseMessage, contextReqs);
        Message parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(logger, activityRequestMessage, false);

        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessage.capture(), anyString(), any(MPFS3Client.class)))
                .thenReturn(Single.just(Pair.of(parentDeciderMessage.getS3MessageKey(), VERSION_ID)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(parentDeciderMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), nullable(String.class), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(parentDeciderMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(parentDeciderMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(parentDeciderMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(parentDeciderMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage)));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);
        Mockito.verify(mpfs3Helper, times(1)).saveMPFMessageToS3(anyString(), anyString(), any(MPFS3Client.class));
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
                                .convertToMessageResponseDetail(subDeciderResponseMessage))))))
                .withMessageProcessingId("child-id")
                .populateS3MessageKeyForSelf();
        Message deciderResponseMessage = MPFBaseUtil.createMockDeciderResponseMessage(logger, deciderRequestMessage);
        mpfIntermediateMessage = new MPFIntermediateMessageV2(deciderResponseMessage, contextReqs);
        Message parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(logger, deciderRequestMessage, false);
        parentDeciderMessage.getContextVariables().put("ParentKey", "ParentValue");
        TLDeciderReturnV2 returnSuccess = MPFBaseUtil.createMockReturnWithDeciderResponse();

        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(parentDeciderMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), anyString(), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(parentDeciderMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(parentDeciderMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(parentDeciderMessage)));

        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.eq(deciderRequestMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(deciderRequestMessage)));
        ArgumentCaptor<String> updatedMessage = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(any(), anyString(), any(MPFS3Client.class)))
                .thenReturn(Single.just(Pair.of(parentDeciderMessage.getS3MessageKey(), VERSION_ID)));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();

        Mockito.verify(mpfs3Helper, times(1)).saveMPFMessageToS3(updatedMessage.capture(),
                anyString(), any(MPFS3Client.class));
        Message capturedMessage = Json.decodeValue(updatedMessage.getAllValues().get(0), Message.class);

        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("getMessageWithUpdatedHistory",
                any(), any(Message.class), any(Message.class));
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
        Message deciderRequestMessage = MPFBaseUtil.createMockDeciderMessage(logger)
                .withMessageProcessingId("child-id")
                .populateS3MessageKeyForSelf();
        Message deciderResponseMessage = MPFBaseUtil.createMockDeciderResponseMessage(logger, deciderRequestMessage);
        mpfIntermediateMessage = new MPFIntermediateMessageV2(deciderResponseMessage, contextReqs);
        Map<String, String> contextVariables = new HashMap<>();
        contextVariables.put("Key1", "Value1");
        contextVariables.put("Key2", "Value2");
        Message parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(logger, deciderRequestMessage, false)
                .withContextVariables(contextVariables);
        TLDeciderReturnV2 returnSuccess = MPFBaseUtil.createMockReturnWithDeciderResponse();
        ArgumentCaptor<SingleMessage<TLObject>> updatedSingleMessage = ArgumentCaptor.forClass(SingleMessage.class);

        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(parentDeciderMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), anyString(), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(parentDeciderMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(parentDeciderMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(parentDeciderMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(parentDeciderMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage)));

        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(deciderResponseMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.error(new Exception("Failed to read child s3 message from S3.")));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();

        Mockito.verify(mpfs3Helper, times(0)).saveMPFMessageToS3(anyString(), anyString(),
                any(MPFS3Client.class));

        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("updateContextVariablesAndProcessNetworkId", any());
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("updateHistoryForParentMessage", any());
        verify(deciderMessageHandlerRx, times(1))
                .processMessage(any(DnpContextRx.class), updatedSingleMessage.capture());
        assertEquals(updatedSingleMessage.getValue().getContextVariables(), contextVariables);
    }
}

