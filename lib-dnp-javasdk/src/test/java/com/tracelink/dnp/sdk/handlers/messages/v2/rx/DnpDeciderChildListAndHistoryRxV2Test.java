/*
 * Copyright (C) 2026. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.message.BaseMessageDetail;
import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.MessageHistoryEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.MessageS3Detail;
import com.tracelink.dnp.adminutils.mpf.message.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.childlist.MessageChildResponseDetails;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.NonRetryableException;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ApplicationManagerFetchAppMessageInfoResponseV6;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.sdk.exceptions.MPFIllegalArgumentException;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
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
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Captor;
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
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static com.tracelink.dnp.adminutils.mpf.message.MPFMessageState.AWAITING_RESPONSE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.AUTHZ_TOKEN_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_AWS_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_TL_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE_ONE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE_PRESIGNED_URL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.VERSION_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderResponseMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockGetObjectResponse;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockNotificationMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeOutboundAppS3Message;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.decodeOutboundPayload;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.updateIntermediateMessageHeadersForDecoupled;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.IS_RETRYABLE_BY_DEFAULT;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.MPF_NON_RETRYABLE_EXCEPTIONS;
import static com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils.decodeMessageStack;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.INVALID_DESTINATION_REGION;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.INVALID_ORIGINATING_REGION_FOR_REQUEST;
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
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@RunWith(PowerMockRunner.class)
@PrepareForTest({
        JsonSchemaManager.class, MPFErrorHandlingUtil.class, DnpDeciderProcessorRxV2.class
})
public class DnpDeciderChildListAndHistoryRxV2Test extends MPFTestBaseHelper {
    private volatile TLDeciderMessageHandlerRxV2<SingleMessage<TLObject>> deciderMessageHandlerRx;
    private volatile DnpDeciderProcessorRxV2 dnpDeciderProcessorRx;
    private EventHeaders eventHeaders;
    private Message message;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private Message responseMessage;
    private MPFIntermediateMessageV2 responseMpfIntermediateMessage;
    private Message parentDeciderMessage;
    private static MPFS3Helper mpfs3Helper;
    private ContextLogger logger;

    @Captor
    private ArgumentCaptor<SingleMessage<TLObject>> singleMessage = ArgumentCaptor.forClass(SingleMessage.class);
    @Captor
    private ArgumentCaptor<Message> s3StaticMessageCaptor = ArgumentCaptor.forClass(Message.class);
    @Captor
    private ArgumentCaptor<Message> s3TransferMessageCaptor = ArgumentCaptor.forClass(Message.class);
    @Captor
    private ArgumentCaptor<Message> updatedMessageCaptor = ArgumentCaptor.forClass(Message.class);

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
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV6.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);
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
        deciderMessageHandlerRx = PowerMockito.mock(Decider.class);
        DnpContextRx context = mock(DnpContextRx.class);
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
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs)
                .withContextLogger(logger);

        responseMessage = MPFBaseUtil.createMockDeciderResponseMessage(logger);
        responseMpfIntermediateMessage = new MPFIntermediateMessageV2(responseMessage, contextReqs)
                .withContextLogger(logger);
        parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(context.log(), responseMessage, false);

        when(messageHeaders.messageType()).thenReturn(message.getMessageType());
        PowerMockito.spy(MPFErrorHandlingUtil.class);
        mockStatic(MPFErrorHandlingUtil.class, invocationOnMock -> {
            if (invocationOnMock.getMethod().getName().equals("handleMessageError")) {
                Object[] args = invocationOnMock.getArguments();
                return Single.error((Throwable) args[5]);
            }
            return invocationOnMock.callRealMethod();
        });

        mpfs3Helper = mock(MPFS3Helper.class);
        try {
            whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3Helper);
        } catch (Exception e) {
            fail("MPFS3Helper initialization failed: " + Arrays.toString(e.getStackTrace()));
        }

        when(mpfs3Helper.getAndDecodeS3File(ArgumentMatchers.same(message.getS3MessageKey()),
                any(ContextLogger.class)))
                .thenReturn(Single.just(message));

        when(mpfs3Helper.getAndDecodeS3File(ArgumentMatchers.same(responseMessage.getS3MessageKey()),
                any(ContextLogger.class)))
                .thenReturn(Single.just(responseMessage));

        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage));

        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage));


        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(), any(Message.class),
                any(ContextLogger.class))).thenReturn(Completable.complete());
        Mockito.when(mpfs3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                        anyString(), anyBoolean()))
                .thenAnswer(invocation -> Single.just(io.vertx.core.json.Json.encode(invocation.getArgument(1))));

        when(mpfs3Helper.saveMPFMessageToS3(s3StaticMessageCaptor.capture(), anyString()))
                .thenAnswer(invocation -> Single.just(invocation.getArgument(1)));
        when(mpfs3Helper.saveMPFMessageToTransferS3(s3TransferMessageCaptor.capture()))
                .thenAnswer(invocation -> {
                    Message message = invocation.getArgument(0);
                    return Single.fromCallable(() -> MPFS3Helper.generateTransferS3KeyForV2Message(message.getMessageProcessingId(),
                            message.getContext().getHeaders().getContext().getOwnerId(), message.getMessageProcessingStartedTime(),
                            message.getContext().getHeaders().getDataspace()));
                });
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), eq(message.getS3MessageKey())))
                .thenReturn(Single.just(message.getS3MessageKey()));
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), eq(parentDeciderMessage.getS3MessageKey())))
                .thenReturn(Single.just(parentDeciderMessage.getS3MessageKey()));

        Vertx vertx = mock(Vertx.class);
        VertxTracer<TraceMessageOperationInformation, TLOperation> mockedTracer = mock(VertxTracer.class);
        VertxInternal vertxInternal = mock(VertxInternal.class);
        when(vertxInternal.tracer()).thenReturn(mockedTracer);
        when(vertx.getDelegate()).thenReturn(vertxInternal);
        JsonObject moduleConfig = mock(JsonObject.class);
        TLMessagePipeline pipeline = mock(TLMessagePipeline.class);
        when(pipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMaxMessageProcessingTimeInMins(1));
        TLMessagePipelineManager pipelineManager = mock(TLMessagePipelineManager.class);
        PowerMockito.when(pipelineManager.getModuleContext()).thenReturn(moduleContext);
        PowerMockito.when(pipelineManager.getContextLogger()).thenReturn(logger);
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
        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());
        initTLBuilderMock(context, mpfIntermediateMessage);
        initTranslationMocks(message, context, logger);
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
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
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false),
                any(MPFS3Helper.class));
        Message capturedMessage = updatedMessageCaptor.getValue();
        SingleMessage<TLObject> capturedSingleMessage = singleMessage.getValue();
        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertTrue(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(ACTIVITY_MESSAGE_SERVICE,
                capturedMessage.getS3Details().getChildList().get(0).getMessageService());
        assertEquals(ACTIVITY_MESSAGE_TYPE,
                capturedMessage.getS3Details().getChildList().get(0).getMessageType());
        assertEquals(AWAITING_RESPONSE, capturedMessage.getMessageState());
        assertEquals(capturedSingleMessage.getContextVariables().size(), 0);
    }

    @Test
    public void deciderUpdateChildListForActivityNullActionTypeTest() throws Exception {
        when(eventHeaders.ownerId()).thenReturn(OWNER_ID_2);
        when(eventHeaders.contextualOwner()).thenReturn(OWNER_ID_2);
        when(((CoreHeadersImpl) eventHeaders).getAuthZToken()).thenReturn(AUTHZ_TOKEN_2);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setRequestList(List.of(requestMessage));
        returnSuccess.withContextVariable("CVKey1", "CVValue1");
        returnSuccess.withContextVariable("CVKey2", "CVValue2");
        returnSuccess.withFact(new TLFactMessageV2()
                .withPayload(new MessagePayload())
                .withMessageType(FACT_MESSAGE_TYPE));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContext()
                        .getAuthzToken().equals(AUTHZ_TOKEN_2))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContextualOwner()
                        .equals(OWNER_ID_2))
                .assertValue(messages -> ((Message) messages.get(0)).getContext().getHeaders().getContext()
                        .getOwnerId().equals(OWNER_ID_2))
                .assertValue(messages -> ((Message) messages.get(1)).getContextVariables().isEmpty())
                .assertValue(messages -> ((Message) messages.get(1)).getContext().getHeaders().getContext()
                        .getAuthzToken().equals(AUTHZ_TOKEN_2))
                .assertValue(messages -> ((Message) messages.get(1)).getContext().getHeaders().getContextualOwner()
                        .equals(OWNER_ID_2))
                .assertValue(messages -> ((Message) messages.get(1)).getContext().getHeaders().getContext()
                        .getOwnerId().equals(OWNER_ID_2));

        verify(deciderMessageHandlerRx, times(1)).processMessage(any(DnpContextRx.class),
                singleMessage.capture());
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false),
                any(MPFS3Helper.class));
        Message capturedMessage = updatedMessageCaptor.getValue();
        SingleMessage<TLObject> capturedSingleMessage = singleMessage.getValue();
        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(ACTIVITY_MESSAGE_SERVICE,
                capturedMessage.getS3Details().getChildList().get(0).getMessageService());
        assertEquals(ACTIVITY_MESSAGE_TYPE,
                capturedMessage.getS3Details().getChildList().get(0).getMessageType());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertNull(capturedMessage.getS3Details().getHistory().get(0).getMessageService());
        assertEquals(FACT_MESSAGE_TYPE,
                capturedMessage.getS3Details().getHistory().get(0).getMessageType());
        assertEquals(AWAITING_RESPONSE, capturedMessage.getMessageState());
        assertEquals(capturedSingleMessage.getContextVariables().size(), 0);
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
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
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false),
                any(MPFS3Helper.class));
        Message capturedMessage = updatedMessageCaptor.getValue();
        SingleMessage<TLObject> capturedSingleMessage = singleMessage.getValue();
        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertTrue(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(ACTIVITY_MESSAGE_SERVICE,
                capturedMessage.getS3Details().getChildList().get(0).getMessageService());
        assertEquals(AWAITING_RESPONSE, capturedMessage.getMessageState());
        assertEquals(ACTIVITY_MESSAGE_TYPE,
                capturedMessage.getS3Details().getChildList().get(0).getMessageType());
        assertEquals(capturedSingleMessage.getContextVariables().size(), 0);
    }

    @Test
    public void deciderUpdateChildListWithPresignedUrlsTest() throws Exception {
        PresignedUrlTestClass originalPayload =
                MPFBaseUtil.createMockTlObjectWithPresignedUrls("originalPresignedUrlValueToUpdate");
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

        PowerMockito.when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors();

        verify(mpfs3Helper, times(4)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), any(Message.class), any(ContextLogger.class));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("updateS3FileForOutgoingRequests", ArgumentMatchers.eq(message.getS3MessageKey()),
                        any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false), any(MPFS3Helper.class));
        Message capturedMessage = updatedMessageCaptor.getValue();
        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(AWAITING_RESPONSE, capturedMessage.getMessageState());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(3, capturedMessage.getS3Details().getHistory().size());
    }

    @Test
    public void deciderUpdateChildListForActivityTest_upstreamLegacyMessage() throws Exception {
        Message legacyMessage = MPFBaseUtil.createMockLegacyMessage(message);
        legacyMessage.setS3MessageKey(message.getS3MessageKey());
        legacyMessage.getContext().setPublishingOwnerId(OWNER_ID);
        MPFIntermediateMessageV2 legacyIntermediateMessage = new MPFIntermediateMessageV2(legacyMessage, contextReqs)
                .withContextLogger(logger);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                .withContextVariable("CVKey1", "CVValue1")
                .withContextVariable("CVKey2", "CVValue2");

        when(mpfs3Helper.getAndDecodeS3File(ArgumentMatchers.eq(MessageKeyUtils.determineS3MessageKey(legacyMessage)),
                any(ContextLogger.class))).thenReturn(Single.just(legacyMessage));
        String legacyMessageKey = MessageKeyUtils.determineS3MessageKey(legacyMessage);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(),
                ArgumentMatchers.eq(legacyMessageKey)))
                .thenReturn(Single.just(legacyMessageKey));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        Map<String, String> originalContextVariables = new HashMap<>(legacyMessage.getContextVariables());
        dnpDeciderProcessorRx
                .processMessage(legacyIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(messages -> ((Message) messages.get(0)).getContextVariables().isEmpty());

        verify(deciderMessageHandlerRx, times(1)).processMessage(any(DnpContextRx.class),
                singleMessage.capture());
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(),
                any(TLDeciderReturnV2.class), eq(false), any(MPFS3Helper.class));
        Message capturedMessage = updatedMessageCaptor.getValue();
        SingleMessage<TLObject> capturedSingleMessage = singleMessage.getValue();
        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertTrue(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(ACTIVITY_MESSAGE_SERVICE,
                capturedMessage.getS3Details().getChildList().get(0).getMessageService());
        assertEquals(ACTIVITY_MESSAGE_TYPE,
                capturedMessage.getS3Details().getChildList().get(0).getMessageType());
        assertEquals(AWAITING_RESPONSE, capturedMessage.getMessageState());
        assertEquals(capturedSingleMessage.getContextVariables().size(), 0);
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> ((Message) val.get(1)).getStack().get(0).getS3VersionId().equals(VERSION_ID));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false),
                any(MPFS3Helper.class));
        Message capturedMessage = updatedMessageCaptor.getValue();
        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(AWAITING_RESPONSE, capturedMessage.getMessageState());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(MPFBaseUtil.FACT_MESSAGE_TYPE,
                capturedMessage.getS3Details().getHistory().get(0).getMessageType());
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors();
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false),
                any(MPFS3Helper.class));
        Message capturedMessage = updatedMessageCaptor.getValue();

        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(AWAITING_RESPONSE, capturedMessage.getMessageState());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(MPFBaseUtil.FACT_MESSAGE_TYPE,
                capturedMessage.getS3Details().getHistory().get(0).getMessageType());
    }

    @Test
    public void deciderUpdateChildListForMultiRegionDeciderAndFactTest() throws Exception {
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions))
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors();
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false),
                any(MPFS3Helper.class));
        Message capturedMessage = updatedMessageCaptor.getValue();

        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(3, capturedMessage.getS3Details().getHistory().size());
        assertEquals(1, capturedMessage.getS3Details().getHistory().stream()
                .map(MessageHistoryEntry::getDestinationTLRegion)
                .filter(destinationRegion -> destinationRegion.equals(OTHER_REGION)).count());
        assertEquals(2, capturedMessage.getS3Details().getHistory().stream()
                .map(MessageHistoryEntry::getDestinationTLRegion)
                .filter(destinationRegion -> destinationRegion.equals(CURRENT_TL_REGION)).count());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(DECIDER_MESSAGE_TYPE,
                capturedMessage.getS3Details().getChildList().get(0).getMessageType());
        assertEquals(OTHER_REGION, capturedMessage.getS3Details().getChildList().get(0).getDestinationTLRegion());
        assertEquals(CURRENT_TL_REGION, capturedMessage.getS3Details().getChildList().get(0).getOriginatingTLRegion());
        assertTrue(capturedMessage.getS3Details().getHistory().stream().map(MessageHistoryEntry::getMessageType)
                .collect(Collectors.toSet()).containsAll(Set.of(FACT_MESSAGE_TYPE,
                        FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE)));
        assertTrue(capturedMessage.getS3Details().getHistory().stream().map(MessageHistoryEntry::getOriginatingTLRegion)
                .allMatch(originatingRegion -> originatingRegion.equals(CURRENT_TL_REGION)));
        assertEquals(AWAITING_RESPONSE, capturedMessage.getMessageState());
    }

    @Test
    public void deciderUpdateChildListForMultiRegionDeciderResponseTest() throws Exception {
        MessageUtils.getLatestMessageStackEntry(message).setOriginatingTLRegion(OTHER_REGION);
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions))
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> val.stream().map(msg -> ((Message) msg).getMessageType()).collect(Collectors.toSet())
                        .containsAll(Set.of(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE)))
                .assertValue(val -> val.stream().map(msg -> decodeOutboundAppS3Message(((Message) msg).getPayload()).getMessageType())
                        .collect(Collectors.toSet()).containsAll(Set.of(FACT_MESSAGE_TYPE, DECIDER_RESPONSE_MESSAGE_TYPE)))
                .assertValue(val -> val.stream().map(msg -> decodeOutboundPayload(((Message) msg).getPayload()).getData().getDestinationTLRegion())
                        .allMatch(OTHER_REGION::equals))
                .assertValue(val -> val.stream().map(msg -> decodeOutboundPayload(((Message) msg).getPayload()).getData())
                        .allMatch(outboundData -> StringUtils.isBlank(outboundData.getPresignedS3MessageFile())));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false),
                any(MPFS3Helper.class));
        Message capturedMessage = updatedMessageCaptor.getValue();

        assertEquals(DECIDER_RESPONSE_MESSAGE_TYPE, capturedMessage.getMessageType());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertTrue(capturedMessage.getS3Details().getChildList().isEmpty());
        assertEquals(3, capturedMessage.getS3Details().getHistory().size());
        assertEquals(1, capturedMessage.getS3Details().getHistory().stream()
                .map(MessageHistoryEntry::getDestinationTLRegion)
                .filter(destinationRegion -> destinationRegion.equals(OTHER_REGION)).count());
        assertEquals(2, capturedMessage.getS3Details().getHistory().stream()
                .map(MessageHistoryEntry::getDestinationTLRegion)
                .filter(destinationRegion -> destinationRegion.equals(CURRENT_TL_REGION)).count());
        assertTrue(capturedMessage.getS3Details().getHistory().stream().map(MessageHistoryEntry::getMessageType)
                .collect(Collectors.toSet()).containsAll(Set.of(FACT_MESSAGE_TYPE,
                        FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE)));
        assertTrue(capturedMessage.getS3Details().getHistory().stream().map(MessageHistoryEntry::getOriginatingTLRegion)
                .allMatch(originatingRegion -> originatingRegion.equals(CURRENT_TL_REGION)));
        assertEquals(MPFMessageState.COMPLETED, capturedMessage.getMessageState());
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors();
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false),
                any(MPFS3Helper.class));
        Message capturedMessage = updatedMessageCaptor.getValue();
        assertFalse(capturedMessage.getS3Details().getChildList().isEmpty());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(1, capturedMessage.getS3Details().getChildList().size());
        assertEquals(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE,
                capturedMessage.getS3Details().getHistory().get(0).getMessageType());
        assertEquals(AWAITING_RESPONSE, capturedMessage.getMessageState());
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> ((Message) val.get(0)).getMessageState().equals(MPFMessageState.COMPLETED));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false),
                any(MPFS3Helper.class));
        Message capturedMessage = updatedMessageCaptor.getValue();
        assertTrue(capturedMessage.getS3Details().getChildList().isEmpty());
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(0, capturedMessage.getS3Details().getChildList().size());
        assertEquals(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE,
                capturedMessage.getS3Details().getHistory().get(0).getMessageType());
        assertEquals(MPFMessageState.COMPLETED, capturedMessage.getMessageState());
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> 2 == val.size())
                .assertValue(val -> FACT_MESSAGE_TYPE.equals(((Message) val.get(0)).getMessageType()))
                .assertValue(val -> DECIDER_RESPONSE_MESSAGE_TYPE.equals(((Message) val.get(1)).getMessageType()))
                .assertValue(val -> ((Message) val.get(1)).getS3Details().getHistory().get(0).getS3MessageKey().startsWith("mpf-system/"))
                .assertValue(val -> ((Message) val.get(1)).getMessageState().equals(MPFMessageState.COMPLETED))
                .assertValue(val -> FACT_MESSAGE_TYPE.equals(((Message) val.get(1)).getS3Details().getHistory()
                        .get(0).getMessageType()))
                .assertValue(val -> updatedMessageCaptor.getAllValues().size() ==
                        ((Message) val.get(1)).getS3Details().getHistory().size());
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false),
                any(MPFS3Helper.class));
        Message capturedMessage = updatedMessageCaptor.getValue();
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertTrue(capturedMessage.getS3Details().getChildList().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(0, capturedMessage.getS3Details().getChildList().size());
        assertEquals(FACT_MESSAGE_TYPE, capturedMessage.getS3Details().getHistory().get(0).getMessageType());
        assertEquals(MPFMessageState.COMPLETED, capturedMessage.getMessageState());
    }

    @Test
    public void deciderUpdateHistoryForDeciderResponseAndDecoupledRequestsAndFactTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload()))
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()))
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withSendNoResponse(true))
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withSendNoResponse(true)
                        .withMessageOptions(new AdminMessageOptions()
                                .withDestinationRegion(OTHER_REGION)))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenAnswer(invocation -> {
                    updateIntermediateMessageHeadersForDecoupled(mpfIntermediateMessage);
                    return Single.just(returnSuccess);
                });
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> 4 == val.size())
                .assertValue(val -> val.stream().map(message -> ((Message) message).getMessageType()).collect(Collectors.toList())
                        .containsAll(List.of(FACT_MESSAGE_TYPE, DECIDER_RESPONSE_MESSAGE_TYPE,
                                DECIDER_MESSAGE_TYPE, FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE)))
                .assertValue(val -> ((Message) val.stream()
                        .filter(message -> ((Message) message).getMessageType().equals(DECIDER_RESPONSE_MESSAGE_TYPE))
                        .findFirst().orElseThrow()).getS3Details().getHistory().size() == 4)
                .assertValue(val -> ((Message) val.stream()
                        .filter(message -> ((Message) message).getMessageType().equals(DECIDER_RESPONSE_MESSAGE_TYPE))
                        .findFirst().orElseThrow()).getMessageState().equals(MPFMessageState.COMPLETED))
                .assertValue(val -> ((Message) val.stream()
                        .filter(message -> ((Message) message).getMessageType().equals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE))
                        .findFirst().orElseThrow()).isSendNoResponse())
                .assertValue(val -> ((Message) val.stream()
                        .filter(message -> ((Message) message).getMessageType().equals(DECIDER_MESSAGE_TYPE))
                        .findFirst().orElseThrow()).isSendNoResponse());
        Message capturedMessage = updatedMessageCaptor.getValue();
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertTrue(capturedMessage.getS3Details().getChildList().isEmpty());
        assertEquals(4, capturedMessage.getS3Details().getHistory().size());
        List<MessageHistoryEntry> historyEntries = capturedMessage.getS3Details().getHistory();
        assertTrue(historyEntries.stream().map(BaseMessageDetail::getMessageType).collect(Collectors.toList())
                .containsAll(List.of(FACT_MESSAGE_TYPE, DECIDER_MESSAGE_TYPE, ACTIVITY_MESSAGE_TYPE, FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE)));
        assertEquals(3, historyEntries.stream().filter(MessageHistoryEntry::isSendNoResponse).count());
        assertFalse(historyEntries.stream().filter(history -> history.getMessageType().equals(FACT_MESSAGE_TYPE))
                .findFirst().orElseThrow().isSendNoResponse());
        assertEquals(MPFMessageState.COMPLETED, capturedMessage.getMessageState());
    }

    @Test
    public void deciderUpdateHistoryForEmptyDeciderResponseAndDecoupledRequestTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withSendNoResponse(true))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        mpfIntermediateMessage.getMessage().setStack(List.of());

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenAnswer(invocation -> {
                    updateIntermediateMessageHeadersForDecoupled(mpfIntermediateMessage);
                    return Single.just(returnSuccess);
                });
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> 1 == val.size())
                .assertValue(val -> ((Message) val.get(0)).getMessageType().equals(ACTIVITY_MESSAGE_TYPE))
                .assertValue(val -> ((Message) val.get(0)).isSendNoResponse());
        Message capturedMessage = updatedMessageCaptor.getValue();
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertTrue(capturedMessage.getS3Details().getChildList().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(ACTIVITY_MESSAGE_TYPE, capturedMessage.getS3Details().getHistory().get(0).getMessageType());
        assertTrue(capturedMessage.getS3Details().getHistory().get(0).isSendNoResponse());
    }

    @Test
    public void deciderResponseIgnoreDuplicatePublishFactTest() {
        // Mock that message was processed initially and sent a coupled decider request
        parentDeciderMessage.setMessageState(AWAITING_RESPONSE);
        parentDeciderMessage.getS3Details().getChildList()
                .add(MessageChildListEntry.convertToChildListEntry(createMockDeciderMessage(logger)));
        parentDeciderMessage.setContextVariables(Map.of("someKey", "toLeave"));
        Map<String, String> originalContextVariables = new HashMap<>(parentDeciderMessage.getContextVariables());
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withSendNoResponse(true))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE)
                .withContextVariable("key", "to_ignore");
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> 2 == value.size())
                .assertValue(value -> FACT_MESSAGE_TYPE.equals(((Message) value.get(0)).getMessageType()))
                .assertValue(value -> DECIDER_MESSAGE_TYPE
                        .equals(((Message) value.get(1)).getMessageType()))
                .assertValue(value -> DECIDER_MESSAGE_SERVICE_ONE
                        .equals(((Message) value.get(1)).getMessageService()));
        Message updatedMessage = updatedMessageCaptor.getValue();
        // 2 new history entries + 1 for child list entry moved to history when receiving response
        assertEquals(3, updatedMessage.getS3Details().getHistory().size());
        assertTrue(updatedMessage.getS3Details().getHistory().stream().map(MessageHistoryEntry::getMessageType)
                .collect(Collectors.toSet())
                .containsAll(Set.of(DECIDER_MESSAGE_TYPE, FACT_MESSAGE_TYPE)));
        // verify mocked new child list entry still there.
        assertEquals(1, updatedMessage.getS3Details().getChildList().size());
        assertEquals(DECIDER_MESSAGE_SERVICE,
                updatedMessage.getS3Details().getChildList().get(0).getMessageService());
        // verify message states will remain unchanged.
        assertEquals(AWAITING_RESPONSE, parentDeciderMessage.getMessageState());
        assertNull(responseMpfIntermediateMessage.getMessageStateHolder().getMessageState());
        assertEquals(updatedMessage.getContextVariables(), originalContextVariables);
    }

    @Test
    public void deciderResponsePublishMultiRegionFactTest() {
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        String pnwId = "testPnwId";
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(new AdminMessageOptions().withDestinationRegion(CURRENT_TL_REGION)))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions
                                .withHeadersOverride(new EventClientRx.HeadersOverride()
                                        .withProcessNetworkId(pnwId))))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        assertSuccessfulMultiRegionFact(dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> pnwId.equals(MPFBaseUtil.decodeOutboundAppS3Message(
                        ((Message) value.get(1)).getPayload()).getContext().getHeaders().getProcessNetworkId()))
                .assertValue(value ->
                        pnwId.equals(((Message) value.get(1)).getContext().getHeaders().getProcessNetworkId())));
    }

    @Test
    public void deciderResponsePublishMultiRegionFactTest_unavailableCurrentRegion() {
        mockUnavailableRegionUtils();
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        String pnwId = "testPnwId";
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(new AdminMessageOptions().withDestinationRegion(null)))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions
                                .withHeadersOverride(new EventClientRx.HeadersOverride()
                                        .withProcessNetworkId(pnwId))))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        assertSuccessfulMultiRegionFact(dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> pnwId.equals(MPFBaseUtil.decodeOutboundAppS3Message(
                        ((Message) value.get(1)).getPayload()).getContext().getHeaders().getProcessNetworkId()))
                .assertValue(value ->
                        pnwId.equals(((Message) value.get(1)).getContext().getHeaders().getProcessNetworkId())));
    }

    @Test
    public void deciderRequestSendMultiRegionRequestTest() {
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        MessageRetrialConfiguration mockRetrialConfig = new MessageRetrialConfiguration()
                .withMaxRetryCount(2)
                .withParkBackOffInSeconds(60000);

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions
                                .withRetrialConfiguration(mockRetrialConfig)))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> 2 == value.size())
                .assertValue(value -> FACT_MESSAGE_TYPE.equals(((Message) value.get(0)).getMessageType()))
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE
                        .equals(((Message) value.get(1)).getMessageType()))
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE
                        .equals(((Message) value.get(1)).getMessageService()))
                .assertValue(value -> DECIDER_MESSAGE_TYPE.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getMessageType()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(MPFBaseUtil.decodeOutboundAppS3Message(
                        ((Message) value.get(1)).getPayload()).getOriginatingTLRegion()))
                .assertValue(value -> s3StaticMessageCaptor.getValue().getMessageProcessingId().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getMessageProcessingId()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(1)).getPayload()).getData().getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(1)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(1)).getOriginatingTLRegion()))
                .assertValue(value -> StringUtils.isBlank(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(1)).getPayload()).getData().getPresignedS3MessageFile()))
                // Test that some inner request values are propagated to outbound request for error handling
                .assertValue(value -> 2 == (MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getStack().size()))
                .assertValue(value -> 2 == ((Message) value.get(1)).getStack().size())
                .assertValue(value -> CURRENT_TL_REGION.equals(MessageUtils.getLatestMessageStackEntry(
                        MPFBaseUtil.decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()))
                        .getOriginatingTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(MessageUtils
                        .getLatestMessageStackEntry((Message) value.get(1)).getOriginatingTLRegion()))
                .assertValue(value -> DECIDER_MESSAGE_SERVICE.equals(MessageUtils.getMessageServiceFromStack(
                        MPFBaseUtil.decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()))))
                .assertValue(value -> DECIDER_MESSAGE_SERVICE
                        .equals(MessageUtils.getMessageServiceFromStack((Message) value.get(1))))
                .assertValue(value -> mockRetrialConfig.getMaxRetryCount() ==
                        (MPFBaseUtil.decodeOutboundAppS3Message(((Message) value.get(1)).getPayload())
                                .getRetrialConfiguration().getMaxRetryCount()))
                .assertValue(value -> mockRetrialConfig.getMaxRetryCount() ==
                        ((Message) value.get(1)).getRetrialConfiguration().getMaxRetryCount())
                .assertValue(value -> mockRetrialConfig.getParkBackOffInSeconds() ==
                        (MPFBaseUtil.decodeOutboundAppS3Message(((Message) value.get(1)).getPayload())
                                .getRetrialConfiguration().getParkBackOffInSeconds()))
                .assertValue(value -> mockRetrialConfig.getParkBackOffInSeconds() ==
                        ((Message) value.get(1)).getRetrialConfiguration().getParkBackOffInSeconds());
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(Message.class),
                eq(s3StaticMessageCaptor.getValue().getS3MessageKey()));
        verify(mpfs3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
        Message updateMessage = updatedMessageCaptor.getValue();
        assertEquals(2, updateMessage.getS3Details().getHistory().size());
        assertTrue(updateMessage.getS3Details().getHistory().stream().map(MessageHistoryEntry::getMessageType)
                .collect(Collectors.toSet())
                .containsAll(Set.of(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, FACT_MESSAGE_TYPE)));
        assertEquals(1, updateMessage.getS3Details().getChildList().size());
        assertEquals(DECIDER_MESSAGE_TYPE, updateMessage.getS3Details().getChildList().get(0).getMessageType());
    }

    @Test
    public void deciderResponseSendMultiRegionRequestTest() {
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        MessageRetrialConfiguration mockRetrialConfig = new MessageRetrialConfiguration()
                .withMaxRetryCount(2)
                .withParkBackOffInSeconds(60000);

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions
                                .withRetrialConfiguration(mockRetrialConfig)))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        String expectedVersionId = "deciderResponseSendMultiRegionRequestTest-versionId";
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), eq(parentDeciderMessage.getS3MessageKey())))
                .thenAnswer(invocation -> {
                    Message message = invocation.getArgument(0);
                    message.setS3VersionId(expectedVersionId);
                    return Single.just(parentDeciderMessage.getS3MessageKey());
                });
        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> 2 == value.size())
                .assertValue(value -> FACT_MESSAGE_TYPE.equals(((Message) value.get(0)).getMessageType()))
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE
                        .equals(((Message) value.get(1)).getMessageType()))
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE
                        .equals(((Message) value.get(1)).getMessageService()))
                .assertValue(value -> DECIDER_MESSAGE_TYPE.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getMessageType()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getDestinationTLRegion()))
                .assertValue(value -> s3StaticMessageCaptor.getValue().getMessageProcessingId()
                        .equals(MPFBaseUtil.decodeOutboundAppS3Message(((Message) value.get(1)).getPayload())
                                .getMessageProcessingId()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(1)).getPayload()).getData().getDestinationTLRegion()))
                .assertValue(value -> StringUtils.isBlank(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(1)).getPayload()).getData().getPresignedS3MessageFile()))
                // Test that some inner request values are propagated to outbound request for error handling
                .assertValue(value -> 2 == (MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getStack().size()))
                .assertValue(value -> 2 == ((Message) value.get(1)).getStack().size())
                .assertValue(value -> DECIDER_MESSAGE_SERVICE.equals(MessageUtils.getMessageServiceFromStack(
                        MPFBaseUtil.decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()))))
                .assertValue(value -> DECIDER_MESSAGE_SERVICE
                        .equals(MessageUtils.getMessageServiceFromStack((Message) value.get(1))))
                .assertValue(value -> expectedVersionId
                        .equals(MessageUtils.getLatestMessageStackEntry(((Message) value.get(1))).getS3VersionId()))
                .assertValue(value -> expectedVersionId.equals(MessageUtils.getLatestMessageStackEntry(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload())).getS3VersionId()))
                .assertValue(value -> mockRetrialConfig.getMaxRetryCount() ==
                        (MPFBaseUtil.decodeOutboundAppS3Message(((Message) value.get(1)).getPayload())
                                .getRetrialConfiguration().getMaxRetryCount()))
                .assertValue(value -> mockRetrialConfig.getMaxRetryCount() ==
                        ((Message) value.get(1)).getRetrialConfiguration().getMaxRetryCount())
                .assertValue(value -> mockRetrialConfig.getParkBackOffInSeconds() ==
                        (MPFBaseUtil.decodeOutboundAppS3Message(((Message) value.get(1)).getPayload())
                                .getRetrialConfiguration().getParkBackOffInSeconds()))
                .assertValue(value -> mockRetrialConfig.getParkBackOffInSeconds() ==
                        ((Message) value.get(1)).getRetrialConfiguration().getParkBackOffInSeconds());
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(Message.class),
                eq(s3StaticMessageCaptor.getValue().getS3MessageKey()));
        verify(mpfs3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
        assertEquals(expectedVersionId,
                MessageUtils.getLatestMessageStackEntry(s3StaticMessageCaptor.getValue()).getS3VersionId());
        Message updatedMessage = updatedMessageCaptor.getValue();
        assertEquals(3, updatedMessage.getS3Details().getHistory().size());
        assertTrue(updatedMessage.getS3Details().getHistory().stream().map(MessageHistoryEntry::getMessageType)
                .collect(Collectors.toSet())
                .containsAll(Set.of(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, FACT_MESSAGE_TYPE)));
        assertEquals(1, updatedMessage.getS3Details().getChildList().size());
        assertEquals(DECIDER_MESSAGE_SERVICE_ONE,
                updatedMessage.getS3Details().getChildList().get(0).getMessageService());
        assertEquals(1, updatedMessage.getS3Details().getHistory().stream().filter(messageHistoryEntry ->
                messageHistoryEntry.getMessageType().equals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE)
                        && MessageUtils.getLatestMessageStackEntry(decodeOutboundAppS3Message(
                                messageHistoryEntry.getPayload())).getS3VersionId().equals(expectedVersionId))
                .count());
    }

    @Test
    public void deciderRequestSendMultiRegionRequestTest_nullCurrentRegion() {
        mockUnavailableRegionUtils();
        mockMultiRegionRequestHandlerResponse(OTHER_REGION);
        assertSuccessfulMultiRegionRequest(dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1));
    }

    @Test
    public void deciderRequestSendMultiRegionRequestTest_nullDestinationRegion() {
        message.setDestinationTLRegion(null);
        mockMultiRegionRequestHandlerResponse(OTHER_REGION);
        assertSuccessfulMultiRegionRequest(dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1));
    }

    @Test
    public void deciderResponseSendMultiRegionRequestTest_nullCurrentAndStackRegion() {
        mockUnavailableRegionUtils();
        MessageUtils.getLatestMessageStackEntry(responseMessage).setOriginatingTLRegion(null);
        mockMultiRegionRequestHandlerResponse(OTHER_REGION);
        assertSuccessfulMultiRegionRequest(dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1));
    }

    @Test
    public void deciderResponseSendMultiRegionRequestTest_nullDestinationAndStackRegion() {
        responseMessage.setDestinationTLRegion(null);
        MessageUtils.getLatestMessageStackEntry(responseMessage).setOriginatingTLRegion(null);
        mockMultiRegionRequestHandlerResponse(OTHER_REGION);
        assertSuccessfulMultiRegionRequest(dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1));
    }

    @Test
    public void deciderSendLargeMultiRegionMessagesTest() {
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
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
                        .withMessageOptions(messageOptions))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> 3 == value.size())
                .assertValue(value -> 2 == value.stream().map(message -> (Message) message)
                        .filter(message -> message.getMessageType().equals(FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE))
                        .count())
                .assertValue(value -> 1 == value.stream().map(message -> (Message) message)
                        .filter(message -> message.getMessageType().equals(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE))
                        .count())
                .assertValue(value -> value.stream()
                        .map(message -> MPFBaseUtil.decodeOutboundPayload(((Message) message).getPayload()))
                        .allMatch(outboundPayload ->
                                OTHER_REGION.equals(outboundPayload.getData().getDestinationTLRegion())))
                .assertValue(value -> 1 == value.stream()
                        .map(message -> MPFBaseUtil.decodeOutboundPayload(((Message) message).getPayload()))
                        .filter(outboundPayload ->
                                StringUtils.isNotBlank(outboundPayload.getData().getAppS3Message()))
                        .count())
                .assertValue(value -> 2 == value.stream()
                        .map(message -> MPFBaseUtil.decodeOutboundPayload(((Message) message).getPayload()))
                        .filter(outboundPayload ->
                                StringUtils.isNotBlank(outboundPayload.getData().getPresignedS3MessageFile()))
                        .count());
        verify(mpfs3Helper, times(5)).saveMPFMessageToS3(any(Message.class), anyString()); // 3 for outbound payload, 1 for context vars, 1 for child list
        verify(mpfs3Helper, times(2)).saveMPFMessageToTransferS3(any(Message.class));
        List<Message> largeMultiRegionMessages = s3TransferMessageCaptor.getAllValues();
        assertEquals(2, largeMultiRegionMessages.size());
        assertTrue(largeMultiRegionMessages.stream().map(Message::getMessageType).collect(Collectors.toSet())
                .containsAll(Set.of(FACT_MESSAGE_TYPE_PRESIGNED_URL, ACTIVITY_MESSAGE_TYPE)));
        assertEquals(5, updatedMessageCaptor.getValue().getS3Details().getHistory().size());
        assertEquals(1, updatedMessageCaptor.getValue().getS3Details().getChildList().size());
    }

    @Test
    public void deciderResponseSendLargeMultiRegionRequestTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()
                                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                        .withMessageOptions(new AdminMessageOptions().withDestinationRegion(OTHER_REGION)))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        String latestParentVersionId = "deciderResponseSendLargeMultiRegionRequestTest-versionId";
        ArgumentCaptor<Message> updatedMessageCaptor = ArgumentCaptor.forClass(Message.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), eq(parentDeciderMessage.getS3MessageKey())))
                .thenAnswer(invocation -> {
                    ((Message) invocation.getArgument(0)).setS3VersionId(latestParentVersionId);
                    return Single.just(parentDeciderMessage.getS3MessageKey());
                });
        Message updatedParentDeciderMessage = parentDeciderMessage.clone();
        updatedParentDeciderMessage.getS3Details().getHistory().add(MessageHistoryEntry
                .convertToHistoryEntry(updatedParentDeciderMessage.getS3Details().getChildList().remove(0)));

        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage));
        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedParentDeciderMessage));
        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getMessageService(), FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), DECIDER_MESSAGE_SERVICE_ONE))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), DECIDER_MESSAGE_SERVICE))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getStack().get(1).getMessageType(), DECIDER_RESPONSE_MESSAGE_TYPE))
                .assertValue(value -> ((Message) value.get(0)).getStack().get(1).getS3VersionId().equals(latestParentVersionId));
        try {
            PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("updateS3FileForOutgoingRequests",
                    eq(parentDeciderMessage.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(),
                    eq(false), any(MPFS3Helper.class));
        } catch (Exception e) {
            fail("Failed to verify updateS3FileForOutgoingRequests due to error: " + e.getMessage());
        }
        assertEquals(1, updatedMessageCaptor.getValue().getS3Details().getChildList().size());
        assertEquals(2, updatedMessageCaptor.getValue().getS3Details().getHistory().size());
        assertEquals(latestParentVersionId,
                MessageUtils.getLatestMessageStackEntry(s3TransferMessageCaptor.getValue()).getS3VersionId());
    }

    @Test
    public void deciderRequestInvalidDestinationRegion() {
        mockMultiRegionRequestHandlerResponse(CURRENT_AWS_REGION);
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFIllegalArgumentException.class)
                .assertErrorMessage(String.format(INVALID_DESTINATION_REGION, CURRENT_AWS_REGION));
        verify(mpfs3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfs3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
    }

    @Test
    public void deciderRequestInvalidOriginatingRegion() {
        mockUnavailableRegionUtils();
        message.setDestinationTLRegion(null);
        mockMultiRegionRequestHandlerResponse(CURRENT_TL_REGION);

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage(INVALID_ORIGINATING_REGION_FOR_REQUEST);
        verify(mpfs3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfs3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
    }

    @Test
    public void deciderResponseInvalidOriginatingRegion() {
        mockUnavailableRegionUtils();
        responseMessage.setDestinationTLRegion(null);
        MessageUtils.getLatestMessageStackEntry(responseMessage).setOriginatingTLRegion(null);
        mockMultiRegionRequestHandlerResponse(CURRENT_TL_REGION);

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertErrorMessage(INVALID_ORIGINATING_REGION_FOR_REQUEST);
        verify(mpfs3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
        verify(mpfs3Helper).saveMPFMessageToS3(eq(parentDeciderMessage), anyString());
        verify(mpfs3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
    }

    @Test
    public void deciderResponseMultiRegionRequestTest_failedS3Save() {
        String errorMessage = "expected error";
        when(mpfs3Helper.saveMPFMessageToTransferS3(any(Message.class)))
                .thenReturn(Single.error(new RuntimeException(errorMessage)));
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload()
                                .withId("a".repeat(MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)))
                        .withMessageOptions(messageOptions))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(RuntimeException.class)
                .assertErrorMessage(errorMessage);
        verify(mpfs3Helper, times(4)).saveMPFMessageToTransferS3(any(Message.class));
        verify(mpfs3Helper, times(8)).saveMPFMessageToS3(any(Message.class), anyString());
        verify(mpfs3Helper, times(4)).saveMPFMessageToTransferS3(any(Message.class));
    }

    @Test
    public void deciderResponseSendRequestTest_prefixFFTurnedOff() {
        when(mpfConfigRetriever.useNewS3Prefix()).thenReturn(false);
        parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(logger, responseMessage, false);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        String latestParentVersionId = "deciderResponseSendRequestTest_prefixFFTurnedOff-versionId";
        ArgumentCaptor<Message> updatedMessageCaptor = ArgumentCaptor.forClass(Message.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), eq(parentDeciderMessage.getS3MessageKey())))
                .thenAnswer(invocation -> {
                    ((Message) invocation.getArgument(0)).setS3VersionId(latestParentVersionId);
                    return Single.just(parentDeciderMessage.getS3MessageKey());
                });
        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage));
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
                .assertValue(value -> ((Message) value.get(0)).getStack().get(1).getS3VersionId().equals(latestParentVersionId));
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
        ArgumentCaptor<Message> updatedMessageCaptor = ArgumentCaptor.forClass(Message.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), eq(parentDeciderMessage.getS3MessageKey())))
                .thenAnswer(invocation -> {
                    ((Message) invocation.getArgument(0)).setS3VersionId(latestParentVersionId);
                    return Single.just(parentDeciderMessage.getS3MessageKey());
                });
        Message updatedParentDeciderMessage = parentDeciderMessage.clone();
        updatedParentDeciderMessage.getS3Details().getHistory().add(MessageHistoryEntry
                .convertToHistoryEntry(updatedParentDeciderMessage.getS3Details().getChildList().remove(0)));

        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedParentDeciderMessage));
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
                .assertValue(value -> ((Message) value.get(0)).getStack().get(1).getS3VersionId().equals(latestParentVersionId));
        assertEquals(1, updatedMessageCaptor.getValue().getS3Details().getChildList().size());
        assertEquals(1, updatedMessageCaptor.getValue().getS3Details().getHistory().size());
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
        ArgumentCaptor<Message> updatedMessageCaptor = ArgumentCaptor.forClass(Message.class);
        List<Message> updatedMessages = new ArrayList<>();
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), eq(parentDeciderMessage.getS3MessageKey())))
                .thenAnswer(invocation -> {
                    Message updatedMessage = invocation.getArgument(0);
                    updatedMessage.setS3VersionId(latestParentVersionId);
                    // Timer request case results in saving the same message object twice, first with just context
                    // variables, then with history update, so capturing here to assert on the first update.
                    updatedMessages.add(updatedMessage.clone());
                    return Single.just(parentDeciderMessage.getS3MessageKey());
                });
        Message updatedParentDeciderMessage = parentDeciderMessage.clone();
        updatedParentDeciderMessage.getS3Details().getHistory()
                .add(MessageHistoryEntry.convertToHistoryEntry(MessageChildListEntry.convertToChildListEntry(
                        createMockNotificationMessage(logger, new MessagePayload()))));
        updatedParentDeciderMessage.getS3Details().getHistory()
                .add(MessageHistoryEntry.convertToHistoryEntry(MessageChildListEntry.convertToChildListEntry(
                        responseMpfIntermediateMessage.getMessage())));
        updatedParentDeciderMessage.getS3Details().getChildList().clear();
        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedParentDeciderMessage));
        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Objects.isNull(((Message) value.get(0)).getMessageService()))
                .assertValue(value -> CollectionUtils.isEmpty(((Message) value.get(0)).getStack()))
                .assertValue(value -> ((Message) value.get(0)).getMessageType().equals(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_V6_TYPE))
                .assertValue(value -> decodeMessageStack(MPFBaseUtil.decodeSubmitTimerPayloadV5((Message) value.get(0)))
                        .get(0).getMessageService().equals(DECIDER_MESSAGE_SERVICE_ONE))
                .assertValue(value -> decodeMessageStack(MPFBaseUtil.decodeSubmitTimerPayloadV5((Message) value.get(0)))
                        .get(1).getMessageService().equals(DECIDER_MESSAGE_SERVICE))
                .assertValue(value -> decodeMessageStack(MPFBaseUtil.decodeSubmitTimerPayloadV5((Message) value.get(0))).size() == 2)
                .assertValue(value -> decodeMessageStack(MPFBaseUtil.decodeSubmitTimerPayloadV5((Message) value.get(0)))
                        .get(1).getMessageType().equals(DECIDER_RESPONSE_MESSAGE_TYPE))
                .assertValue(value -> decodeMessageStack(MPFBaseUtil.decodeSubmitTimerPayloadV5((Message) value.get(0)))
                        .get(1).getS3VersionId().equals(latestParentVersionId));
        assertEquals(3, updatedMessages.size());
        assertEquals(1, updatedMessages.get(0).getS3Details().getHistory().size());
        assertEquals(parentDeciderMessage.getContextVariables().size(),
                updatedMessages.get(0).getContextVariables().size());
        assertEquals(2, updatedMessages.get(1).getS3Details().getHistory().size());
        assertEquals(1, updatedMessages.get(1).getContextVariables().size());
        assertEquals(contextVariableValue, updatedMessages.get(1).getContextVariables().get(contextVariableKey));
        assertEquals(3, updatedMessages.get(2).getS3Details().getHistory().size());
        assertEquals(latestParentVersionId, decodeMessageStack(MPFBaseUtil.decodeSubmitTimerPayloadV5(updatedMessages.get(2).getS3Details().getHistory().get(2).getPayload()))
                        .get(1).getS3VersionId());
        assertEquals(1, updatedMessages.get(2).getContextVariables().size());
        assertEquals(contextVariableValue, updatedMessages.get(2).getContextVariables().get(contextVariableKey));
    }

    @Test
    public void deciderResponseSendMultiRegionRequestReprocessedMessageTest() {
        String contextVariableKey = "deciderResponseSendMultiRegionRequestReprocessedMessageTest-cvKey";
        String contextVariableValue = "deciderResponseSendMultiRegionRequestReprocessedMessageTest-cvVal";
        Message mockMultiRegionRequest = MPFBaseUtil.createMockActivityMessage(logger)
                .withStack(responseMpfIntermediateMessage.getMessage().getStack())
                .withDestinationTLRegion(OTHER_REGION);
        MessageUtils.getLatestMessageStackEntry(mockMultiRegionRequest)
                .setMessageType(responseMpfIntermediateMessage.getMessage().getMessageType());

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(new AdminMessageOptions()
                                .withDestinationRegion(OTHER_REGION)))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                .withContextVariable(contextVariableKey, contextVariableValue);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        String latestParentVersionId = "deciderResponseSendMultiRegionRequestReprocessedMessageTest-versionId";
        ArgumentCaptor<Message> updatedMessageCaptor = ArgumentCaptor.forClass(Message.class);
        List<Message> updatedMessages = new ArrayList<>();
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), eq(parentDeciderMessage.getS3MessageKey())))
                .thenAnswer(invocation -> {
                    Message updatedMessage = invocation.getArgument(0);
                    updatedMessage.setS3VersionId(latestParentVersionId);
                    // Multi-region request case results in saving the same message object twice, first with context
                    // variables, then with history update, so capturing here to assert on the first update.
                    updatedMessages.add(updatedMessage.clone());
                    return Single.just(parentDeciderMessage.getS3MessageKey());
                });
        Message updatedParentDeciderMessage = parentDeciderMessage.clone();
        updatedParentDeciderMessage.getS3Details().getHistory()
                .add(MessageHistoryEntry.convertToHistoryEntry(MessageChildListEntry.convertToChildListEntry(
                        createMockNotificationMessage(logger, new MessagePayload()))));
        updatedParentDeciderMessage.getS3Details().getHistory()
                .add(MessageHistoryEntry.convertToHistoryEntry(MessageChildListEntry.convertToChildListEntry(
                        responseMpfIntermediateMessage.getMessage())));
        updatedParentDeciderMessage.getS3Details().getChildList().clear();
        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()),
                any(ContextLogger.class)))
                .thenReturn(Single.just(updatedParentDeciderMessage));
        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE
                        .equals(((Message) value.get(0)).getMessageService()))
                .assertValue(value -> DECIDER_MESSAGE_SERVICE
                        .equals(MessageUtils.getMessageServiceFromStack((Message) value.get(0))))
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE
                        .equals(((Message) value.get(0)).getMessageType()))
                .assertValue(value -> DECIDER_MESSAGE_SERVICE_ONE.equals(decodeOutboundAppS3Message(
                        ((Message) value.get(0)).getPayload()).getStack().get(0).getMessageService()))
                .assertValue(value -> DECIDER_MESSAGE_SERVICE.equals(MessageUtils.getMessageServiceFromStack(
                        decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()))))
                .assertValue(value -> 2 ==
                        decodeOutboundAppS3Message(((Message) value.get(0)).getPayload()).getStack().size())
                .assertValue(value -> DECIDER_RESPONSE_MESSAGE_TYPE.equals(MessageUtils.getLatestMessageStackEntry(
                        decodeOutboundAppS3Message(((Message) value.get(0)).getPayload())).getMessageType()))
                .assertValue(value -> latestParentVersionId.equals(MessageUtils.getLatestMessageStackEntry(
                        decodeOutboundAppS3Message(((Message) value.get(0)).getPayload())).getS3VersionId()));
        assertEquals(3, updatedMessages.size());
        assertEquals(1, updatedMessages.get(0).getS3Details().getHistory().size());
        assertEquals(parentDeciderMessage.getContextVariables().size(),
                updatedMessages.get(0).getContextVariables().size());
        assertEquals(2, updatedMessages.get(1).getS3Details().getHistory().size());
        assertEquals(1, updatedMessages.get(1).getContextVariables().size());
        assertEquals(contextVariableValue, updatedMessages.get(1).getContextVariables().get(contextVariableKey));
        assertEquals(3, updatedMessages.get(2).getS3Details().getHistory().size());
        assertEquals(latestParentVersionId, MessageUtils.getLatestMessageStackEntry(
                decodeOutboundAppS3Message(updatedMessages.get(2).getS3Details().getHistory().get(2).getPayload()))
                .getS3VersionId());
        assertEquals(1, updatedMessages.get(2).getContextVariables().size());
        assertEquals(contextVariableValue, updatedMessages.get(2).getContextVariables().get(contextVariableKey));
        assertEquals(latestParentVersionId,
                MessageUtils.getLatestMessageStackEntry(s3StaticMessageCaptor.getValue()).getS3VersionId());
    }

    @Test
    public void deciderResponseSendMultiRegionRequestReprocessedMessageTest_s3VersionIdNotCorrupted() {
        String contextVariableKey = "deciderResponseSendMultiRegionRequestReprocessedMessageTest-cvKey";
        String contextVariableValue = "deciderResponseSendMultiRegionRequestReprocessedMessageTest-cvVal";

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(new AdminMessageOptions()
                                .withDestinationRegion(OTHER_REGION)))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)
                .withContextVariable(contextVariableKey, contextVariableValue);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        String latestParentVersionId = "deciderResponseSendMultiRegionRequestReprocessedMessageTest-versionId";
        ArgumentCaptor<Message> updatedMessageCaptor = ArgumentCaptor.forClass(Message.class);
        List<Message> updatedMessages = new ArrayList<>();
        AtomicInteger count = new AtomicInteger();
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), eq(parentDeciderMessage.getS3MessageKey())))
                .thenAnswer(invocation -> {
                    if (count.getAndIncrement() < 2) {
                        Message updatedMessage = invocation.getArgument(0);
                        updatedMessage.setS3VersionId(latestParentVersionId);
                        // Multi-region request case results in saving the same message object twice, first with context
                        // variables, then with history update, so capturing here to assert on the first update.
                        updatedMessages.add(updatedMessage.clone());
                        return Single.just(parentDeciderMessage.getS3MessageKey());
                    }
                    throw new RetryableException("Second call error");
                });

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage, mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(RetryableException.class);

        ArgumentCaptor<MessageStackEntry> parentStackEntryCaptor = ArgumentCaptor.forClass(MessageStackEntry.class);
        Mockito.verify(mpfs3Helper, times(3)).getAndDecodeS3File(parentStackEntryCaptor.capture(), eq(false), any(ContextLogger.class));
        for (MessageStackEntry messageStackEntry : parentStackEntryCaptor.getAllValues()) {
            assertEquals(MessageUtils.getLatestMessageStackEntry(responseMessage).getS3VersionId(), messageStackEntry.getS3VersionId());
        }
    }

    @Test
    public void deciderRequestSendResponseTest() {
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
        AtomicLong expectedRequestTotalMessageSize = new AtomicLong();
        message.setTotalMessageSize(Json.encode(message).get().length());
        when(mpfs3Helper.getAndDecodeS3File(ArgumentMatchers.same(message.getS3MessageKey()),
                any(ContextLogger.class)))
                .thenReturn(Single.just(message.clone()));

        String latestParentVersionId = "deciderRequestSendResponseTest-versionId";
        // Header stack is added between setting totalMessageSize and processing message making calculation inexact
        int allowedDelta = 200;
        ArgumentCaptor<Message> updatedMessageCaptor = ArgumentCaptor.forClass(Message.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), eq(message.getS3MessageKey())))
                .thenAnswer(invocation -> {
                    Message updatedMessage = invocation.getArgument(0);
                    updatedMessage.setS3VersionId(latestParentVersionId);
                    expectedRequestTotalMessageSize.set(Json.encode(updatedMessage).orElse("").length());
                    return Single.just(message.getS3MessageKey());
                });
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getMessageType(), FACT_MESSAGE_TYPE))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(1)).getMessageService(), DECIDER_MESSAGE_SERVICE_ONE))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(1)).getStack().get(0).getMessageService(), DECIDER_MESSAGE_SERVICE_ONE))
                .assertValue(value -> ((Message) value.get(1)).getStack().size() == 1)
                .assertValue(value -> Strings.CS.contains(((Message) value.get(1)).getStack().get(0).getMessageType(), DECIDER_MESSAGE_TYPE))
                .assertValue(value -> ((Message) value.get(1)).getStack().get(0).getS3VersionId().equals(VERSION_ID))
                .assertValue(value -> ((Message) value.get(1)).getS3Details().getHistory().size() == 1)
                .assertValue(value -> Math.abs(((Message) value.get(1)).getS3Details().getRequestDetails().getRequestTotalMessageSize()
                        - expectedRequestTotalMessageSize.get()) <= allowedDelta);
        assertEquals(1, updatedMessageCaptor.getValue().getS3Details().getHistory().size());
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
        ArgumentCaptor<Message> updatedMessageCaptor = ArgumentCaptor.forClass(Message.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), eq(message.getS3MessageKey())))
                .thenAnswer(invocation -> {
                    ((Message) invocation.getArgument(0)).setS3VersionId(latestParentVersionId);
                    return Single.just(message.getS3MessageKey());
                });
        Message updatedParentDeciderMessage = createMockDeciderResponseMessage(logger, message.clone());
        updatedParentDeciderMessage.getS3Details().getHistory().add(MessageHistoryEntry.convertToHistoryEntry(
                MessageChildListEntry.convertToChildListEntry(createMockNotificationMessage(logger))));
        when(mpfs3Helper.getAndDecodeS3File(eq(message.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedParentDeciderMessage));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> Strings.CS.contains(((Message) value.get(0)).getMessageType(), FACT_MESSAGE_TYPE))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(1)).getMessageService(), DECIDER_MESSAGE_SERVICE_ONE))
                .assertValue(value -> Strings.CS.contains(((Message) value.get(1)).getStack().get(0).getMessageService(), DECIDER_MESSAGE_SERVICE_ONE))
                .assertValue(value -> ((Message) value.get(1)).getStack().size() == 1)
                .assertValue(value -> Strings.CS.contains(((Message) value.get(1)).getStack().get(0).getMessageType(), DECIDER_MESSAGE_TYPE))
                .assertValue(value -> ((Message) value.get(1)).getStack().get(0).getS3VersionId().equals(VERSION_ID))
                .assertValue(value -> ((Message) value.get(1)).getS3Details().getHistory().size() == 2)
                .assertValue(value -> ((Message) value.get(1)).getS3Details().getRequestDetails().getRequestTotalMessageSize()
                        == updatedParentDeciderMessage.getS3Details().getRequestDetails().getRequestTotalMessageSize());
        assertEquals(2, updatedMessageCaptor.getValue().getS3Details().getHistory().size());
    }

    @Test
    public void emptyChildListTest() throws Exception {
        TLDeciderReturnV2 returnSuccess = MPFBaseUtil.createMockReturnWithDeciderResponse();
        Message activityRequestMessage = MPFBaseUtil.createMockActivityMessage(logger);
        Message activityResponseMessage = MPFBaseUtil.createMockActivityResponseMessage(logger,
                activityRequestMessage.getMessageProcessingId());
        mpfIntermediateMessage = new MPFIntermediateMessageV2(activityResponseMessage, contextReqs)
                .withContextLogger(logger);
        Message parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(logger, activityRequestMessage, false)
                .withS3Details(new MessageS3Detail().withChildList(Collections.emptyList()));

        when(mpfs3Helper.getMPFMessageFromS3(eq(MessageKeyUtils.determineS3MessageKey(parentDeciderMessage)), anyString(),
                any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage).get()));
        when(mpfs3Helper.getMPFMessageFromS3(anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(createMockGetObjectResponse(Json.encode(parentDeciderMessage).get(), VERSION_ID)));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors();
        Mockito.verify(mpfs3Helper, never()).saveMPFMessageToS3(any(Message.class), anyString());
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("moveActivityFromChildListToHistory", any(), any(), any(MPFS3Helper.class));
    }

    @Test
    public void deciderErrorInUpdatingChildListTest() throws Exception {
        when(mpfs3Helper.saveMPFMessageToS3(any(Message.class), ArgumentMatchers.eq(message.getS3MessageKey())))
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
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(err -> err.getMessage().equals("Failed to save message to S3"));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(4)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false),
                any(MPFS3Helper.class));
    }

    @Test
    public void deciderErrorInS3ReadTest() throws Exception {
        when(mpfs3Helper.getAndDecodeS3File(ArgumentMatchers.same(message.getMessageProcessingId()), anyString(), any(ContextLogger.class)))
                .thenReturn(Single.error(new Exception("Failed to read message from s3")));
        when(mpfs3Helper.getAndDecodeS3File(ArgumentMatchers.same(message.getS3MessageKey()), any(ContextLogger.class)))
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
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test()
                .awaitCount(1)
                .assertError(err -> err.getMessage().equals("Failed to read message from s3"));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(4)).invoke("updateS3FileForOutgoingRequests",
                eq(message.getS3MessageKey()), any(MPFIntermediateMessageV2.class), anyList(), any(), eq(false),
                any(MPFS3Helper.class));
    }

    @Test
    public void deciderActivityResponseTest() throws Exception {
        TLDeciderReturnV2 returnSuccess = MPFBaseUtil.createMockReturnWithDeciderResponse();
        Message activityRequestMessage = MPFBaseUtil.createMockActivityMessage(logger);
        Message activityResponseMessage = MPFBaseUtil.createMockActivityResponseMessage(logger,
                activityRequestMessage.getMessageProcessingId());
        mpfIntermediateMessage = new MPFIntermediateMessageV2(activityResponseMessage, contextReqs)
                .withContextLogger(logger);
        Message parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(logger, activityRequestMessage, false);

        ArgumentCaptor<String> ownerIds = ArgumentCaptor.forClass(String.class);
        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), anyString()))
                .thenReturn(Single.just(parentDeciderMessage.getS3MessageKey()));
        when(mpfs3Helper.getAndDecodeS3File(ArgumentMatchers.same(parentDeciderMessage.getMessageProcessingId()),
                anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage.withS3VersionId(VERSION_ID)));
        when(mpfs3Helper.getAndDecodeS3File(ArgumentMatchers.eq(parentDeciderMessage.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage));
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors();
        Message capturedMessage = updatedMessageCaptor.getValue();
        Mockito.verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(Message.class), anyString());
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("moveActivityFromChildListToHistory", any(), any(), any(MPFS3Helper.class));
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertTrue(capturedMessage.getS3Details().getChildList().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(0, capturedMessage.getS3Details().getChildList().size());
        assertEquals(MPFMessageClass.ACTIVITY_REQUEST, capturedMessage.getS3Details().getHistory().get(0).getMessageClass());
        assertEquals(MPFMessageClass.ACTIVITY_RESPONSE, capturedMessage.getS3Details().getHistory().get(0).getResponse().getMessageClass());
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
        mpfIntermediateMessage = new MPFIntermediateMessageV2(activityResponseMessage, contextReqs)
                .withContextLogger(logger);
        Message parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(logger, activityRequestMessage, false);

        when(mpfs3Helper.saveMPFMessageToS3(updatedMessageCaptor.capture(), anyString()))
                .thenReturn(Single.just(parentDeciderMessage.getS3MessageKey()));

        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getMessageProcessingId()),
                nullable(String.class), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage.withS3VersionId(VERSION_ID)));
        when(mpfs3Helper.getAndDecodeS3File(ArgumentMatchers.eq(parentDeciderMessage.getS3MessageKey()),
                any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage));
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors();
        Message capturedMessage = updatedMessageCaptor.getValue();
        Mockito.verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(Message.class), anyString());
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("moveActivityFromChildListToHistory", any(), any(), any(MPFS3Helper.class));
        assertFalse(capturedMessage.getS3Details().getHistory().isEmpty());
        assertTrue(capturedMessage.getS3Details().getChildList().isEmpty());
        assertEquals(1, capturedMessage.getS3Details().getHistory().size());
        assertEquals(0, capturedMessage.getS3Details().getChildList().size());
        assertEquals(MPFMessageClass.ACTIVITY_REQUEST, capturedMessage.getS3Details().getHistory().get(0).getMessageClass());
        assertEquals(MPFMessageClass.ACTIVITY_RESPONSE, capturedMessage.getS3Details().getHistory().get(0).getResponse().getMessageClass());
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
                .withS3Details(new MessageS3Detail().withHistory(new ArrayList<>(List.of(MessageHistoryEntry
                        .convertToHistoryEntry(MessageChildListEntry.convertToChildListEntry(subDeciderRequestMessage)
                                .withResponse(MessageChildResponseDetails
                                        .convertToMessageResponseDetail(subDeciderResponseMessage)))))))
                .withMessageProcessingId("child-id");
        MessageKeyUtils.populateS3MessageKeyForSelf(deciderRequestMessage);
        Message deciderResponseMessage = MPFBaseUtil.createMockDeciderResponseMessage(logger, deciderRequestMessage);
        mpfIntermediateMessage = new MPFIntermediateMessageV2(deciderResponseMessage, contextReqs)
                .withContextLogger(logger);
        Message parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(logger, deciderRequestMessage, false);
        parentDeciderMessage.getContextVariables().put("ParentKey", "ParentValue");
        TLDeciderReturnV2 returnSuccess = MPFBaseUtil.createMockReturnWithDeciderResponse();

        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), anyBoolean(), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage.withS3VersionId(VERSION_ID)));


        when(mpfs3Helper.getAndDecodeS3File(ArgumentMatchers.eq(deciderRequestMessage.getS3MessageKey()),
                any(ContextLogger.class))).thenReturn(Single.just(deciderRequestMessage));
        when(mpfs3Helper.saveMPFMessageToS3(any(Message.class), anyString()))
                .thenReturn(Single.just(parentDeciderMessage.getS3MessageKey()));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors();

        Mockito.verify(mpfs3Helper, times(1)).saveMPFMessageToS3(updatedMessageCaptor.capture(),
                anyString());
        Message capturedMessage = updatedMessageCaptor.getValue();

        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1)).invoke("getMessageWithUpdatedHistory",
                any(), any(Message.class), any(Message.class), any(MPFS3Helper.class));
        assertEquals(capturedMessage.getMessageProcessingId(), parentDeciderMessage.getMessageProcessingId());
        assertEquals(MPFMessageClass.DECIDER_REQUEST, capturedMessage.getS3Details().getHistory().get(0).getMessageClass());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getMessageProcessingId(),
                deciderRequestMessage.getMessageProcessingId());
        assertEquals(MPFMessageClass.DECIDER_RESPONSE,
                capturedMessage.getS3Details().getHistory().get(0).getResponse().getMessageClass());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getResponse().getMessageProcessingId(),
                deciderRequestMessage.getMessageProcessingId());
        assertEquals(capturedMessage.getS3Details().getHistory().get(0).getResponse().getContextVariables(),
                parentDeciderMessage.getContextVariables());
        assertEquals(0, capturedMessage.getS3Details().getHistory().get(0).getContextVariables().size());
        List<MessageHistoryEntry> childHistory =
                capturedMessage.getS3Details().getHistory().get(0).getChildHistoryList();
        assertEquals(1, childHistory.size());
        assertEquals(0, childHistory.get(0).getContextVariables().size());
        assertEquals(0, childHistory.get(0).getResponse().getContextVariables().size());
    }

    @Test
    public void deciderResponseFromDeciderWithChildReadErrorTest() throws Exception {
        Message deciderRequestMessage = MPFBaseUtil.createMockDeciderMessage(logger)
                .withMessageProcessingId("child-id");
        MessageKeyUtils.populateS3MessageKeyForSelf(deciderRequestMessage);
        Message deciderResponseMessage = MPFBaseUtil.createMockDeciderResponseMessage(logger, deciderRequestMessage);
        mpfIntermediateMessage = new MPFIntermediateMessageV2(deciderResponseMessage, contextReqs)
                .withContextLogger(logger);
        Map<String, String> contextVariables = new HashMap<>();
        contextVariables.put("Key1", "Value1");
        contextVariables.put("Key2", "Value2");
        Message parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(logger, deciderRequestMessage, false)
                .withContextVariables(contextVariables);
        TLDeciderReturnV2 returnSuccess = MPFBaseUtil.createMockReturnWithDeciderResponse();
        ArgumentCaptor<SingleMessage<TLObject>> updatedSingleMessage = ArgumentCaptor.forClass(SingleMessage.class);

        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), eq(true), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage.withS3VersionId(VERSION_ID)));
        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), eq(false), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage));
        when(mpfs3Helper.getAndDecodeS3File(ArgumentMatchers.eq(parentDeciderMessage.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage));

        when(mpfs3Helper.getAndDecodeS3File(ArgumentMatchers.same(parentDeciderMessage.getMessageProcessingId()),
                anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage.withS3VersionId(VERSION_ID)));
        when(mpfs3Helper.getAndDecodeS3File(ArgumentMatchers.same(parentDeciderMessage.getMessageProcessingId()), anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage.withS3VersionId(VERSION_ID)));
        when(mpfs3Helper.getAndDecodeS3File(ArgumentMatchers.same(parentDeciderMessage.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage));

        when(mpfs3Helper.getAndDecodeS3File(ArgumentMatchers.same(deciderResponseMessage.getS3MessageKey()), any(ContextLogger.class)))
                .thenReturn(Single.error(new Exception("Failed to read child s3 message from S3.")));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage,  mpfs3Helper)
                .test().awaitCount(1)
                .assertNoErrors();

        Mockito.verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class), anyString());

        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("updateContextVariablesAndProcessNetworkId", any(), any(Message.class),
                        any(MessageStackEntry.class), any(MPFS3Helper.class));
        PowerMockito.verifyPrivate(dnpDeciderProcessorRx, times(1))
                .invoke("updateHistoryForParentMessage", any(), any(Message.class), any(MPFS3Helper.class));
        verify(deciderMessageHandlerRx, times(1))
                .processMessage(any(DnpContextRx.class), updatedSingleMessage.capture());
        assertEquals(updatedSingleMessage.getValue().getContextVariables(), contextVariables);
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

    /**
     * Mock handler response for sending one fact to the current region and one request to the given region
     * @param destinationTLRegion Region to send the request to.
     */
    private void mockMultiRegionRequestHandlerResponse(String destinationTLRegion) {
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(destinationTLRegion);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions))
                .withFact(new TLFactMessageV2()
                        .withPayload(new MessagePayload())
                        .withMessageType(FACT_MESSAGE_TYPE))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
    }

    /**
     * Assert on the outgoing messages and child list updates for a multi-region request and same-region fact.
     * @param testObserver Test observer from processMessage call
     */
    private void assertSuccessfulMultiRegionRequest(TestObserver<List<MPFPayloadBase>> testObserver) {
        testObserver
                .assertNoErrors()
                .assertValue(value -> 2 == value.size())
                .assertValue(value -> FACT_MESSAGE_TYPE.equals(((Message) value.get(0)).getMessageType()))
                .assertValue(value -> FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE
                        .equals(((Message) value.get(1)).getMessageType()))
                .assertValue(value -> DECIDER_MESSAGE_TYPE.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getMessageType()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getOriginatingTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(MessageUtils.getLatestMessageStackEntry(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload())).getOriginatingTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(1)).getOriginatingTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(1)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(MessageUtils
                        .getLatestMessageStackEntry((Message) value.get(1)).getOriginatingTLRegion()));
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(Message.class),
                eq(s3StaticMessageCaptor.getValue().getS3MessageKey()));
        verify(mpfs3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
        Message updatedMessage = updatedMessageCaptor.getValue();
        assertEquals(3, updatedMessage.getS3Details().getHistory().size());
        assertTrue(updatedMessage.getS3Details().getHistory().stream().map(MessageHistoryEntry::getMessageType)
                .collect(Collectors.toSet())
                .containsAll(Set.of(FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE, FACT_MESSAGE_TYPE)));
        assertEquals(1, updatedMessage.getS3Details().getChildList().size());
        assertEquals(DECIDER_MESSAGE_SERVICE_ONE,
                updatedMessage.getS3Details().getChildList().get(0).getMessageService());
        assertEquals(CURRENT_TL_REGION, updatedMessage.getS3Details().getChildList().get(0).getOriginatingTLRegion());
    }

    private void assertSuccessfulMultiRegionFact(TestObserver<List<MPFPayloadBase>> testObserver) {
        testObserver
                .assertValue(value -> 2 == value.size())
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getOriginatingTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(((Message) value.get(0)).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(MessageUtils.getLatestMessageStackEntry(
                        ((Message) value.get(0))).getOriginatingTLRegion()))
                .assertValue(value -> DECIDER_MESSAGE_SERVICE_ONE.equals(((Message) value.get(0)).getMessageService()))
                .assertValue(value -> FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE
                        .equals(((Message) value.get(1)).getMessageType()))
                .assertValue(value -> FACT_MESSAGE_TYPE.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getMessageType()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getDestinationTLRegion()))
                .assertValue(value -> CURRENT_TL_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getOriginatingTLRegion()))
                .assertValue(value -> s3StaticMessageCaptor.getValue().getMessageProcessingId()
                        .equals(MPFBaseUtil.decodeOutboundAppS3Message(((Message) value.get(1)).getPayload())
                                .getMessageProcessingId()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(1)).getPayload()).getData().getDestinationTLRegion()))
                .assertValue(value -> StringUtils.isBlank(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(1)).getPayload()).getData().getPresignedS3MessageFile()));
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(Message.class),
                eq(s3StaticMessageCaptor.getValue().getS3MessageKey()));
        verify(mpfs3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class));
        Message updateMessageValue = updatedMessageCaptor.getValue();
        assertEquals(2, updateMessageValue.getS3Details().getHistory().size());
        assertTrue(updateMessageValue.getS3Details().getHistory().stream().map(MessageHistoryEntry::getMessageType)
                .collect(Collectors.toSet())
                .containsAll(Set.of(FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE, FACT_MESSAGE_TYPE)));
        assertEquals(1, updateMessageValue.getS3Details().getChildList().size());
        assertEquals(DECIDER_MESSAGE_TYPE, updateMessageValue.getS3Details().getChildList().get(0).getMessageType());
    }
}

