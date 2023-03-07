/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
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
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.MessageHistoryEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MessagePayload;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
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
import org.junit.Ignore;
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
import java.util.Set;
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
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE_PRESIGNED_URL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.VERSION_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockGetObjectResponse;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockNotificationMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.FORWARDING_OUTBOUND_REQUEST_MESSAGE_TYPE;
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
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doAnswer;
import static org.powermock.api.mockito.PowerMockito.doReturn;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@RunWith(PowerMockRunner.class)
@PrepareForTest({
        JsonSchemaManager.class, DnpBaseMessageProcessorV2.class, MPFErrorHandlingUtil.class,
        DnpDeciderProcessorRxV2.class, EnvironmentUtils.class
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
    private EventHeaders eventHeaders;
    private DnpContextRx context = mock(DnpContextRx.class);
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";
    private static MPFS3Helper mpfs3Helper;
    private ArgumentCaptor<Message> s3StaticMessageCaptor;
    private ArgumentCaptor<Message> s3TransferMessageCaptor;


    @Captor
    private ArgumentCaptor<List<MessageStackEntry>> messageStackCaptor;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DnpDeciderProcessorRxV2Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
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
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV1.class;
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
        Mockito.when(context.log()).thenReturn(logger);
        Headers headers = mock(Headers.class);
        eventHeaders = mock(EventHeadersImpl.class);
        MessageHeaders messageHeaders = mock(MessageHeaders.class);
        Mockito.when(context.headers()).thenReturn(headers);
        Mockito.when(context.headers().event()).thenReturn(eventHeaders);
        Mockito.when(context.headers().message()).thenReturn(messageHeaders);
        Mockito.when(context.headers().event().ownerId()).thenReturn(OWNER_ID);
        TransportClientRx transportClient = mock(TransportClientRx.class);
        EventClientRx eventClient = mock(EventClientRx.class);
        initGetModelObjectTreeMock("src/test/resources/data/mpf/getModeledObjectTree.json", eventClient);
        when(transportClient.events()).thenReturn(eventClient);
        when(context.transport()).thenReturn(transportClient);
        message = MPFBaseUtil.createMockDeciderMessage(logger);
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);
        s3StaticMessageCaptor = ArgumentCaptor.forClass(Message.class);
        s3TransferMessageCaptor = ArgumentCaptor.forClass(Message.class);
        Mockito.when(messageHeaders.messageType()).thenReturn(message.getMessageType());
        messageStackCaptor = ArgumentCaptor.forClass(List.class);
        PowerMockito.mockStatic(MPFErrorHandlingUtil.class);
        PowerMockito.when(MPFErrorHandlingUtil.handleMessageError(any(MPFIntermediateMessageV2.class),
                        messageStackCaptor.capture(), anyBoolean(), any(Throwable.class), any(MPFS3Helper.class),
                        any(MPFS3Client.class)))
                .thenAnswer((Answer<Single<List<MPFPayloadBase>>>) invocationOnMock -> {
                    Object[] args = invocationOnMock.getArguments();
                    return Single.error((Throwable) args[3]);
                });
        when(MPFErrorHandlingUtil.mpfRetryFunctionV2(any(ContextLogger.class))).thenCallRealMethod();
        when(MPFErrorHandlingUtil.shouldFailImmediately(any(Throwable.class))).thenCallRealMethod();

        responseMessage = MPFBaseUtil.createMockDeciderResponseMessage(logger);
        responseMpfIntermediateMessage = new MPFIntermediateMessageV2(responseMessage, contextReqs);
        parentDeciderMessage = MPFBaseUtil.createMockParentDeciderMessage(context.log(), responseMessage, false);

        mpfs3Helper = mock(MPFS3Helper.class);
        try {
            whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfs3Helper);
        } catch (Exception e) {
            Assert.fail("MPFS3Helper initialization failed: " + Arrays.toString(e.getStackTrace()));
        }

        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(message.getS3MessageKey()), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(message)));

        when(mpfs3Helper.getMPFMessageFromS3(ArgumentMatchers.same(responseMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(responseMessage)));

        when(mpfs3Helper.getMPFMessageFromS3(eq(parentDeciderMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), nullable(String.class), any(MPFS3Client.class),
                any(ContextLogger.class))).thenReturn(Single.just(Json.encode(parentDeciderMessage)));
        when(mpfs3Helper.getMPFMessageFromS3(eq(parentDeciderMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(createMockGetObjectResponse(Json.encode(parentDeciderMessage), VERSION_ID)));
        when(mpfs3Helper.getMPFMessageFromS3(eq(parentDeciderMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage)));

        when(mpfs3Helper.getAndDecodeS3File(any(MessageStackEntry.class), any(HeadersInternalRequestHeaderV2.class),
                anyBoolean(), any(MPFS3Client.class), any(ContextLogger.class))).thenCallRealMethod();
        when(mpfs3Helper.getAndDecodeS3File(anyString(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenCallRealMethod();
        when(mpfs3Helper.getAndDecodeS3File(anyString(), anyLong(), anyString(), anyString(), anyString(),
                any(MPFS3Client.class), any(ContextLogger.class))).thenCallRealMethod();

        when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(), anyString(), anyString(),
                anyString(), anyBoolean(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());
        Mockito.when(mpfs3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                        anyString(), any(MPFS3Client.class)))
                .thenAnswer(invocation -> Single.just(io.vertx.core.json.Json.encode(invocation.getArgument(1))));

        when(mpfs3Helper.saveMPFMessageToS3(s3StaticMessageCaptor.capture(), anyString(), any(MPFS3Client.class)))
                .thenAnswer(invocation -> Single.just(invocation.getArgument(1)));
        when(mpfs3Helper.saveMPFMessageToTransferS3(s3TransferMessageCaptor.capture(), any(MPFS3Client.class)))
                .thenAnswer(invocation -> {
                    Message message = invocation.getArgument(0);
                    return Single.fromCallable(() -> MPFS3Helper.generateS3KeyForV2Message(message.getMessageProcessingId(),
                            message.getContext().getHeaders().getContext().getOwnerId(),
                            message.getMessageProcessingStartedTime(), message.getContext().getHeaders().getDataspace(),
                            S3TypeEnum.TRANSFER));
                });

        Vertx vertx = mock(Vertx.class);
        JsonObject moduleConfig = mock(JsonObject.class);
        TLMessagePipelineManager pipelineManager = mock(TLMessagePipelineManager.class);
        PowerMockito.when(pipelineManager.getModuleContext()).thenReturn(moduleContext);
        PowerMockito.when(pipelineManager.getContextLogger()).thenReturn(logger);
        DnpMessageProcessorV2Builder messageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(deciderMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(deciderMessageHandlerRx))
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
                        .withPipelineManager(pipelineManager);
        disableTranslateDnpDeciderProcessorRx = new DnpDeciderProcessorRxV2(disableTranslateProcessorBuilder);
        disableTranslateDnpDeciderProcessorRx = PowerMockito.spy(disableTranslateDnpDeciderProcessorRx);
        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());
        initTLBuilderMock(context, mpfIntermediateMessage);
        initTranslationMocks(message, context, logger);
        try {
            doAnswer((Answer) invocation -> Single.just(invocation.getArgument(0)))
                    .when(dnpDeciderProcessorRx, "getMessageWithUpdatedHistory",
                    any(MPFIntermediateMessageV2.class), any(Message.class), any(Message.class));
        } catch (Exception e) {
            Assert.fail("Failed to mock getMessageWithUpdatedHistory. Error: " + e);
        }
        try {
            doReturn(Completable.complete()).when(dnpDeciderProcessorRx, "updateS3FileForOutgoingRequests",
                    anyString(), any(MPFIntermediateMessageV2.class), anyList(), any(), anyBoolean());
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2);
    }

    @Test
    public void deciderPositiveRoutingFallbackTest() {
        Message messageWithUpdatedOwner = message.clone();
        messageWithUpdatedOwner.getContext().withPublishingOwnerId(OWNER_ID_2);
        MPFIntermediateMessageV2 intermediateMessageV2 = new MPFIntermediateMessageV2(messageWithUpdatedOwner,
                contextReqs);

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(intermediateMessageV2)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), "app-name:decider-service:v1"))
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
                anyString(), any(MPFS3Client.class))).thenReturn(Single.just(Json.encode(presignedUrlPayload)));
        ArgumentCaptor<SingleMessage<TLObject>> singleMessageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), singleMessageCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));

        PowerMockito.when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), anyString(), anyString(), anyBoolean(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Completable.complete());

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();

        verify(mpfs3Helper, times(4)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), anyString(), anyString(), anyBoolean(), any(MPFS3Client.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                anyString(), any(MPFS3Client.class));
        assertEquals(singleMessageCaptor.getValue().getPayload(), presignedUrlPayload);
    }

    @Test
    public void deciderResponseTest() {
        when(mpfs3Helper.getAndDecodeS3File(eq(message.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class))).thenReturn(Single.just(message));

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE_ONE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setRequestList(List.of(requestMessage));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:decider-service-one:v1"))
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
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageContext()
                        .equals(message.getContext()));
    }

    @Test
    public void deciderResponseTest_legacyMessage() {
        Message legacyMessage = MPFBaseUtil.createMockLegacyMessage(message);
        MPFIntermediateMessageV2 legacyIntermediateMessage = new MPFIntermediateMessageV2(legacyMessage, contextReqs);
        when(mpfs3Helper.getAndDecodeS3File(eq(legacyMessage.determineS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class))).thenReturn(Single.just(legacyMessage));

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE_ONE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setRequestList(List.of(requestMessage));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(legacyIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 1)
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingId()
                        .equals(legacyMessage.getMessageProcessingId()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingStartedTime()
                        == legacyMessage.getMessageProcessingStartedTime())
                .assertValue(value -> ((Message) value.get(0)).getS3MessageKey().equals(legacyMessage.determineS3MessageKey()))
                .assertValue(value -> ((Message) value.get(0)).getS3MessageFile().equals(legacyMessage.getMessageProcessingId()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageContext()
                        .equals(legacyMessage.getContext()));
    }

    @Test
    public void deciderResponseUpdateContextTest() {
        Mockito.when(eventHeaders.ownerId()).thenReturn(OWNER_ID_2);
        Mockito.when(eventHeaders.contextualOwner()).thenReturn(OWNER_ID_2);
        Mockito.when(((CoreHeadersImpl) eventHeaders).getAuthZToken()).thenReturn(AUTHZ_TOKEN_2);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withPayload(new MessagePayload())
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE))
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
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
        requestMessage.setMessageType(MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService("unknown");
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setRequestList(List.of(requestMessage));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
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
    public void timerMessageCreateSuccessTest1() {

        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();

        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE_ONE);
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> (value.size() == 2));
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> (value.size() == 1));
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertError(err -> err instanceof MPFBadRequestException);
    }

    @Test
    public void deciderResponse_OutOfBoundTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE_ONE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setRequestList(List.of(requestMessage));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        mpfIntermediateMessage.getMessage().getStack().clear();
        mpfIntermediateMessage.getMessage().getStack().add(new MessageStackEntry()
                .withMessageProcessingId("id")
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withMessageService(DECIDER_MESSAGE_SERVICE)
                .withS3VersionId("parentVersionId"));
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 1)
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingId().equals(getS3IdForMessage()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingStartedTime() == getProcessingStartedTimeForMessage());
        verify(mpfs3Helper, times(1)).getAndDecodeS3File(eq(message.getS3MessageKey()),
                eq(VERSION_ID), any(MPFS3Client.class), any(ContextLogger.class));
    }

    @Test
    public void deciderActivityRequest_OutOfBoundTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        mpfIntermediateMessage.getMessage().getStack().clear();
        mpfIntermediateMessage.getMessage().getStack().add(new MessageStackEntry()
                .withMessageProcessingId("id")
                .withMessageType(DECIDER_MESSAGE_TYPE)
                .withMessageService(DECIDER_MESSAGE_SERVICE));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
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
        requestMessageStackEntry.setS3VersionId(expectedRequestVersionId);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        // Test that a response message will use s3Details from the latest message, but request details from versioned message
        parentDeciderMessage.setMessageType(DECIDER_RESPONSE_MESSAGE_TYPE);
        Message originalRequestMessage = parentDeciderMessage.clone().withMessageType(DECIDER_MESSAGE_TYPE)
                .withS3VersionId(expectedRequestVersionId);
        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()),
                eq(expectedRequestVersionId), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(originalRequestMessage));
        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getMessageProcessingId()),
                eq(parentDeciderMessage.getMessageProcessingStartedTime()), anyString(), anyString(),
                eq(expectedRequestVersionId), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(originalRequestMessage));

        Message updatedLatestRequestMessage = parentDeciderMessage.clone().withS3VersionId(VERSION_ID);
        updatedLatestRequestMessage.getS3Details().getHistory().add(MessageHistoryEntry.convertToHistoryEntry(
                MessageChildListEntry.convertToChildListEntry(createMockNotificationMessage(logger))));
        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedLatestRequestMessage));

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), parentMessageStackEntry.getMessageService()))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), parentMessageStackEntry.getMessageService()))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 1)
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageType()
                        .equals(DECIDER_MESSAGE_TYPE))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getHistory().size()
                        == updatedLatestRequestMessage.getS3Details().getHistory().size());
        verify(mpfs3Helper, times(1)).getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()),
                eq(expectedRequestVersionId), any(MPFS3Client.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).getAndDecodeS3File(eq(requestMessageStackEntry),
                any(HeadersInternalRequestHeaderV2.class), eq(true), any(MPFS3Client.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).getAndDecodeS3File(eq(parentDeciderMessage.getMessageProcessingId()),
                eq(parentDeciderMessage.getMessageProcessingStartedTime()), anyString(), anyString(),
                eq(expectedRequestVersionId), any(MPFS3Client.class), any(ContextLogger.class));
    }

    @Test
    public void deciderResponseSendResponseReprocessedMessageTest_failVersionedRead() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE)
                .withRequest(new TLRequestMessageV2()
                        .withPayload(new MessagePayload())
                        .withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE));
        MessageStackEntry parentMessageStackEntry = responseMessage.getStack().get(responseMessage.getStack().size() - 2);
        MessageStackEntry requestMessageStackEntry = MessageUtils.getLatestMessageStackEntry(responseMessage);
        String expectedRequestVersionId = "requestVersionId";
        requestMessageStackEntry.setS3VersionId(expectedRequestVersionId);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        // Test that a response message will use s3Details from the latest message, try to use request details from
        // versioned message, and fallback to latest version if versioned read fails
        parentDeciderMessage.setMessageType(DECIDER_RESPONSE_MESSAGE_TYPE);

        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getMessageProcessingId()),
                eq(parentDeciderMessage.getMessageProcessingStartedTime()), anyString(), anyString(),
                eq(expectedRequestVersionId), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(parentDeciderMessage.clone().withS3VersionId(expectedRequestVersionId)));
        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()),
                eq(expectedRequestVersionId), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.error(new RuntimeException("Failed to read versioned request message")));

        Message updatedLatestRequestMessage = parentDeciderMessage.clone().withS3VersionId(VERSION_ID);
        updatedLatestRequestMessage.getS3Details().getHistory().add(MessageHistoryEntry.convertToHistoryEntry(
                MessageChildListEntry.convertToChildListEntry(createMockNotificationMessage(logger))));
        when(mpfs3Helper.getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(updatedLatestRequestMessage));

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), parentMessageStackEntry.getMessageService()))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), parentMessageStackEntry.getMessageService()))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 1)
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageType()
                        .equals(DECIDER_RESPONSE_MESSAGE_TYPE))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getHistory().size()
                        == updatedLatestRequestMessage.getS3Details().getHistory().size());
        verify(mpfs3Helper, times(1)).getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()),
                eq(expectedRequestVersionId), any(MPFS3Client.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).getAndDecodeS3File(eq(parentDeciderMessage.getS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class));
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageType(), DECIDER_RESPONSE_MESSAGE_TYPE));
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
        when(mpfs3Helper.getMPFMessageFromS3(eq(parentDeciderMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), eq(expectedRequestVersionId), any(MPFS3Client.class),
                any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage.withContextVariables(testContextVars))));
        when(mpfs3Helper.getMPFMessageFromS3(eq(parentDeciderMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(createMockGetObjectResponse(
                        Json.encode(parentDeciderMessage.withContextVariables(null)), VERSION_ID)));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), singleMessageCaptor.capture()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageType(), DECIDER_RESPONSE_MESSAGE_TYPE));
        assertEquals(testContextVars, singleMessageCaptor.getValue().getContextVariables());
    }

    @Test
    public void deciderResponseSendRequestTest_legacyMessage() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        Message legacyResponseMessage = MPFBaseUtil.createMockLegacyMessage(responseMessage);
        MPFIntermediateMessageV2 legacyResponseIntermediateMessage = new MPFIntermediateMessageV2(legacyResponseMessage,
                contextReqs);
        when(mpfs3Helper.getMPFMessageFromS3(eq(legacyResponseMessage.determineS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(legacyResponseMessage)));

        Message parentDeciderMessage = MPFBaseUtil.createMockLegacyMessage(MPFBaseUtil
                .createMockParentDeciderMessage(context.log(), legacyResponseMessage, false));

        when(mpfs3Helper.getMPFMessageFromS3(eq(parentDeciderMessage.getMessageProcessingId()),
                anyString(), anyString(), anyLong(), any(MPFS3Client.class)))
                .thenReturn(Single.just(createMockGetObjectResponse(Json.encode(parentDeciderMessage), VERSION_ID)));
        when(mpfs3Helper.getMPFMessageFromS3(eq(parentDeciderMessage.determineS3MessageKey()),
                any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Single.just(Json.encode(parentDeciderMessage)));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(legacyResponseIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageType(), DECIDER_RESPONSE_MESSAGE_TYPE));
    }

    @Test
    public void deciderResponseSendRequestUpdateContextTest() {
        Mockito.when(eventHeaders.ownerId()).thenReturn(OWNER_ID_2);
        Mockito.when(eventHeaders.contextualOwner()).thenReturn(OWNER_ID_2);
        Mockito.when(((CoreHeadersImpl) eventHeaders).getAuthZToken()).thenReturn(AUTHZ_TOKEN_2);
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(ACTIVITY_MESSAGE_TYPE)
                        .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                        .withPayload(new MessagePayload()))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(),
                        "app-name:activity-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(0).getMessageService(),
                        "app-name:decider-service-one:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageService(),
                        "app-name:decider-service:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 2)
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(1).getMessageType(),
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
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        String pnwId = "testPnwId";
        int maxRetries = 10;
        int parkAndBackoff = 100;
        requestMessage.setMessageOptions(new MessageOptions().withHeadersOverride(new EventClientRx.HeadersOverride()
                .withProcessNetworkId(pnwId)).withRetrialConfiguration(new MessageRetrialConfiguration()
                .withMaxRetryCount(maxRetries).withParkBackOffInSeconds(parkAndBackoff)));
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        returnSuccess.setRequestList(List.of(requestMessage));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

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
                .assertValue(value -> pnwId.equals(((Message) value.get(0)).getContext().getHeaders().getProcessNetworkId()))
                .assertValue(value -> maxRetries == ((Message) value.get(0)).getRetrialConfiguration().getMaxRetryCount())
                .assertValue(value -> parkAndBackoff == ((Message) value.get(0)).getRetrialConfiguration().getParkBackOffInSeconds());
    }

    @Test
    public void deciderResponsePublishFactMessageOptionsTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(DECIDER_RESPONSE_MESSAGE_TYPE);
        requestMessage.setMessageService(DECIDER_MESSAGE_SERVICE_ONE);
        requestMessage.setPayload(new MessagePayload());
        String pnwId = "testPnwId";
        TLFactMessageV2 factMessageV2 = new TLFactMessageV2().withMessageOptions(
                new MessageOptions().withHeadersOverride(new EventClientRx.HeadersOverride()
                        .withProcessNetworkId(pnwId)));
        factMessageV2.withPayload(new MessagePayload()).withMessageType(FACT_MESSAGE_TYPE);
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(requestMessage);
        returnSuccess.withFact(factMessageV2);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> value.size() == 2)
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageType(), FACT_MESSAGE_TYPE))
                .assertValue(value -> pnwId.equals(((Message) value.get(0)).getContext().getHeaders().getProcessNetworkId()))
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
                .assertValue(value -> ((Message) value.get(1)).getS3Details().getRequestDetails().getRequestMessageContext().getPublishingOwnerId()
                        .equals(parentDeciderMessage.getContext().getPublishingOwnerId()));
    }

    @Test
    public void deciderResponsePublishMultiRegionFactTest() {
        MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(OTHER_REGION);
        String pnwId = "testPnwId";
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2()
                .withRequest(new TLRequestMessageV2()
                        .withMessageType(DECIDER_MESSAGE_TYPE)
                        .withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withPayload(new MessagePayload()))
                .withFact(new TLFactMessageV2()
                        .withMessageType(FACT_MESSAGE_TYPE)
                        .withPayload(new MessagePayload())
                        .withMessageOptions(messageOptions
                                .withHeadersOverride(new EventClientRx.HeadersOverride()
                                        .withProcessNetworkId(pnwId))))
                .withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> 2 == value.size())
                .assertValue(value -> DECIDER_MESSAGE_SERVICE_ONE.equals(((Message) value.get(0)).getMessageService()))
                .assertValue(value -> FORWARDING_OUTBOUND_FACT_MESSAGE_TYPE
                        .equals(((Message) value.get(1)).getMessageType()))
                .assertValue(value -> FACT_MESSAGE_TYPE.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getMessageType()))
                .assertValue(value -> pnwId.equals(MPFBaseUtil.decodeOutboundAppS3Message(
                        ((Message) value.get(1)).getPayload()).getContext().getHeaders().getProcessNetworkId()))
                .assertValue(value ->
                        pnwId.equals(((Message) value.get(1)).getContext().getHeaders().getProcessNetworkId()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getDestinationTLRegion()))
                .assertValue(value -> s3StaticMessageCaptor.getValue().getMessageProcessingId().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getMessageProcessingId()))
                .assertValue(value -> OTHER_REGION.equals(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(1)).getPayload()).getData().getDestinationTLRegion()))
                .assertValue(value -> StringUtils.isBlank(MPFBaseUtil.decodeOutboundPayload(
                        ((Message) value.get(1)).getPayload()).getData().getPresignedS3MessageFile()));
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(Message.class),
                eq(s3StaticMessageCaptor.getValue().getS3MessageKey()), any(MPFS3Client.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class),
                any(MPFS3Client.class));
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
                .processMessage(mpfIntermediateMessage)
                .test()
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
                .assertValue(value -> s3StaticMessageCaptor.getValue().getMessageProcessingId().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getMessageProcessingId()))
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
                eq(s3StaticMessageCaptor.getValue().getS3MessageKey()), any(MPFS3Client.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class),
                any(MPFS3Client.class));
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

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage)
                .test()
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
                .assertValue(value -> s3StaticMessageCaptor.getValue().getMessageProcessingId().equals(MPFBaseUtil
                        .decodeOutboundAppS3Message(((Message) value.get(1)).getPayload()).getMessageProcessingId()))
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
                eq(s3StaticMessageCaptor.getValue().getS3MessageKey()), any(MPFS3Client.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class),
                any(MPFS3Client.class));
    }

    @Test
    @Ignore // TODO TL-1602 remove ignore, once kafkaStoragePayloadSize is checked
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
                .processMessage(mpfIntermediateMessage)
                .test()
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
        verify(mpfs3Helper, times(3)).saveMPFMessageToS3(any(Message.class),
                anyString(), any(MPFS3Client.class));
        verify(mpfs3Helper, times(2)).saveMPFMessageToTransferS3(any(Message.class),
                any(MPFS3Client.class));
        List<Message> largeMultiRegionMessages = s3TransferMessageCaptor.getAllValues();
        assertEquals(2, largeMultiRegionMessages.size());
        assertTrue(largeMultiRegionMessages.stream().map(Message::getMessageType).collect(Collectors.toSet())
                .containsAll(Set.of(FACT_MESSAGE_TYPE_PRESIGNED_URL, ACTIVITY_MESSAGE_TYPE)));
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
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(MPFBadRequestException.class, "Invalid messageType "
                                + DECIDER_MESSAGE_TYPE + " for decider handler response.");
        verify(mpfs3Helper, times(0)).saveMPFMessageToS3(any(Message.class),
                anyString(), any(MPFS3Client.class));
        verify(mpfs3Helper, times(0)).saveMPFMessageToTransferS3(any(Message.class),
                any(MPFS3Client.class));
    }

    @Test
    @Ignore // TODO TL-1602 remove ignore, once kafkaStoragePayloadSize is checked
    public void deciderResponseMultiRegionRequestTest_failedS3Save() {
        String errorMessage = "expected error";
        when(mpfs3Helper.saveMPFMessageToTransferS3(any(Message.class), any(MPFS3Client.class)))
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
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(RuntimeException.class, errorMessage);
        verify(mpfs3Helper, times(1)).saveMPFMessageToS3(any(Message.class),
                anyString(), any(MPFS3Client.class));
        verify(mpfs3Helper, times(1)).saveMPFMessageToTransferS3(any(Message.class),
                any(MPFS3Client.class));
    }

    @Test
    public void deciderResponseEmptyButStackHasEntryTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2());

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertError(IllegalArgumentException.class)
                .assertError(err -> err.getMessage().equals("messageType on outgoing response is empty"));
    }

    @Test
    public void deciderResponseEmptyPayloadTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2().withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertError(IllegalArgumentException.class)
                .assertError(err -> err.getMessage().equals("payload on outgoing response is empty"));
    }

    @Test
    public void responseSendDeciderResponseEmptyPayloadTest() {
        int expectedStackSize = responseMessage.getStack().size();
        String expectedLastMessageService = responseMessage.getStack().get(expectedStackSize - 1).getMessageService();
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2().withMessageType(DECIDER_RESPONSE_MESSAGE_TYPE));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(responseMpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertError(IllegalArgumentException.class)
                .assertError(err -> err.getMessage().equals("payload on outgoing response is empty"));
        List<MessageStackEntry> capturedStack = messageStackCaptor.getValue();
        assertEquals(expectedStackSize, capturedStack.size());
        assertEquals(expectedLastMessageService, capturedStack.get(capturedStack.size() - 1).getMessageService());
    }

    @Test
    public void deciderResponseEmptyAndStackIsEmptyTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2());

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        mpfIntermediateMessage.getMessage().setStack(Collections.emptyList());
        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void deciderResponseNonEmptyContextVariablesTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2());
        returnSuccess.withContextVariable("Key", "Value");

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertError(err -> err instanceof IllegalArgumentException);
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertError(err -> err instanceof MPFBadRequestException);
    }

    @Test
    public void deciderResponseLoopPreventionTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        TLRequestMessageV2 requestMessage = new TLRequestMessageV2();
        requestMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.setRequestList(List.of(requestMessage));

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertError(MPFBadRequestException.class)
                .assertError(err -> err.getMessage().contains("Invalid messageType"));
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getPayload(), "hello apt"));
    }

    @Test
    public void disableTranslateFlagTest() throws Exception {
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

        Mockito.when(disableTranslateDeciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));
        PowerMockito.doReturn(Completable.complete()).when(disableTranslateDnpDeciderProcessorRx,
                "updateS3FileForOutgoingRequests", anyString(), any(MPFIntermediateMessageV2.class), anyList(),
                any(), anyBoolean());
        disableTranslateDnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getPayload(), k1));
    }

    @Test
    public void noDecisionMessageFailureTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertFailure(MPFBadRequestException.class);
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

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        PowerMockito.when(mpfs3Helper.copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                        anyString(), anyString(), anyString(), anyBoolean(), any(MPFS3Client.class), any(ContextLogger.class)))
                .thenReturn(Completable.error(new MPFBadRequestException("Failed to copy presigned url field")));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(MPFBadRequestException.class, "Failed to copy presigned url field");

        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), anyMap(),
                anyString(), anyString(), anyString(), anyBoolean(), any(MPFS3Client.class), any(ContextLogger.class));
        verify(deciderMessageHandlerRx, times(1)).processMessage(any(), any());
        verifyStatic(MPFErrorHandlingUtil.class, times(1));
        MPFErrorHandlingUtil.handleMessageError(same(mpfIntermediateMessage), eq(message.getStack()), anyBoolean(),
                any(MPFBadRequestException.class), any(MPFS3Helper.class), any(MPFS3Client.class));
    }

    @Test
    public void transientExceptionFailureTest() {
        try {
            Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new MPFRetryableException("Expected", 503)));

            dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage).blockingGet();
            fail();
        } catch (Exception e) {
            Mockito.verify(deciderMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                    .processMessage(any(), any());
            Assert.assertTrue(e.getCause() instanceof MPFRetryableException);
        }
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
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MPFRetryableException("Expected", 503)));
        List<PresignedUrlTestClass> mockPresignedUrlPayloads =
                MPFBaseUtil.createMockTlObjectsWithPresignedUrls(EnvironmentUtils.getMessageRetries() + 1);
        PowerMockito.when(mpfs3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(),
                        anyString(), any(MPFS3Client.class)))
                .thenReturn(Single.just(Json.encode(mockPresignedUrlPayloads.get(0))))
                .thenReturn(Single.just(Json.encode(mockPresignedUrlPayloads.get(1))))
                .thenReturn(Single.just(Json.encode(mockPresignedUrlPayloads.get(2))))
                .thenReturn(Single.just(Json.encode(mockPresignedUrlPayloads.get(3))));
        ArgumentCaptor<SingleMessage<TLObject>> singleMessageCaptor = ArgumentCaptor.forClass(SingleMessage.class);
        mpfIntermediateMessage.getMessage().setPayload(mpfS3Payload);
        try {
            Mockito.when(deciderMessageHandlerRx.processMessage(any(), singleMessageCaptor.capture()))
                    .thenReturn(Single.error(new MPFRetryableException("Expected", 503)));

            dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage).blockingGet();
            fail();
        } catch (Exception e) {
            Mockito.verify(deciderMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                    .processMessage(any(), any());
            Assert.assertTrue(e.getCause() instanceof MPFRetryableException);
            verify(mpfs3Helper, times(EnvironmentUtils.getMessageRetries() + 1))
                    .generatePresignedUrlsFromMPFS3Location(anyList(), anyMap(), anyString(),
                            any(MPFS3Client.class));
            assertEquals(singleMessageCaptor.getAllValues().stream().map(SingleMessage::getPayload)
                    .collect(Collectors.toList()), mockPresignedUrlPayloads);
            ArgumentCaptor<MPFIntermediateMessageV2> failedMessageCaptor =
                    ArgumentCaptor.forClass(MPFIntermediateMessageV2.class);
            verifyStatic(MPFErrorHandlingUtil.class, times(1));
            MPFErrorHandlingUtil.handleMessageError(failedMessageCaptor.capture(), eq(message.getStack()), anyBoolean(),
                    any(MPFRetryableException.class), any(MPFS3Helper.class), any(MPFS3Client.class));
            assertEquals(failedMessageCaptor.getValue().getMessage().getPayload(), mpfS3Payload);
        }
    }

    @Test
    public void transientExceptionFailureTest_responseMessage() {
        int expectedStackSize = responseMessage.getStack().size();
        String expectedLastMessageService = responseMessage.getStack().get(expectedStackSize - 1).getMessageService();
        try {
            Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new MPFRetryableException("Expected", 503)));

            dnpDeciderProcessorRx.processMessage(responseMpfIntermediateMessage).blockingGet();
            fail();
        } catch (Exception e) {
            Mockito.verify(deciderMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                    .processMessage(any(), any());
            Assert.assertTrue(e.getCause() instanceof MPFRetryableException);
            List<MessageStackEntry> capturedStack = messageStackCaptor.getValue();
            assertEquals(expectedStackSize, capturedStack.size());
            assertEquals(expectedLastMessageService, capturedStack.get(capturedStack.size() - 1).getMessageService());
        }
    }

    @Test
    public void customRetryableExceptionTest() {
        mockStatic(EnvironmentUtils.class);
        PowerMockito.when(EnvironmentUtils.getMpfRetryableExceptions())
                .thenReturn(List.of("com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException"));
        try {
            Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new ServiceTemporaryUnavailableException("en", Maps.newHashMap())));

            dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage).blockingGet();
            fail();
        } catch (Exception e) {
            Mockito.verify(deciderMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                    .processMessage(any(), any());
            Assert.assertTrue(e.getCause() instanceof ServiceTemporaryUnavailableException);
        }
    }

    @Test
    public void childCustomRetryableExceptionTest() {
        mockStatic(EnvironmentUtils.class);
        PowerMockito.when(EnvironmentUtils.getMpfRetryableExceptions())
                .thenReturn(List.of("com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException"));
        try {
            Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new ChildServiceTemporaryUnavailableException("en", Maps.newHashMap())));

            dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage).blockingGet();
            fail();
        } catch (Exception e) {
            Mockito.verify(deciderMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                    .processMessage(any(), any());
            Assert.assertTrue(e.getCause() instanceof ChildServiceTemporaryUnavailableException);
        }
    }

    @Test
    public void permanentExceptionFailureTest() {
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MessageProcessException("PERMANENT_ERROR_MESSAGE", new HashMap<>())));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MessageProcessException.class, "PERMANENT_ERROR_MESSAGE");


        Mockito.verify(deciderMessageHandlerRx, times(1))
                .processMessage(any(), any());
    }

    @Test
    public void handlerThrowExceptionFailureTest() {
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage)
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(IllegalStateException.class,
                        "Illegal State");

        Mockito.verify(deciderMessageHandlerRx, times(1))
                .processMessage(any(), any());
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
