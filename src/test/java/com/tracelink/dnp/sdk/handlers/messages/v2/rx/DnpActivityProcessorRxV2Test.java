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
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFRetryableException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLActivityMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLActivityReturnV2;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.Data;
import com.tracelink.dnp.pojos.environmentmanager.mpferrorpayloadv1.EnvironmentManagerMpfErrorPayloadV1;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MessagePayload;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.pojos.PresignedUrlTestClass;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.testcontainers.shaded.org.apache.commons.lang.StringUtils;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.AUTHZ_TOKEN;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE_PRESIGNED_URL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PRESIGNED_URL_PAYLOAD_SCHEMA_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockNestedErrorPayload;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getNestedInitiatingPayload;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.ERROR_MESSAGE_PAYLOAD_SCHEMA;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;
import static org.powermock.api.mockito.PowerMockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@PrepareForTest({
        ClassLoader.class, RedisClientHolder.class,
        JsonSchemaManager.class, MPFErrorHandlingUtil.class, DnpBaseMessageProcessorV2.class
})
@RunWith(PowerMockRunner.class)
public class DnpActivityProcessorRxV2Test extends MPFTestBaseHelper {
    private volatile TLActivityMessageHandlerRxV2<TLObject> activityMessageHandlerRx;
    private volatile DnpActivityProcessorRxV2 dnpActivityProcessorRx;
    private volatile TLActivityMessageHandlerRxV2<TLObject> disableTranslateActivityMessageHandlerRx;
    private volatile DnpActivityProcessorRxV2 disableTranslateDnpActivityProcessorRx;
    private Message message;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private EventHeaders eventHeaders;
    private static ModuleContext moduleContext;
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";
    private static MPFS3Helper mpfS3Helper;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DnpActivityProcessorRxV2Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DnpActivityProcessorRxV2Test.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        ClassLoader classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV1.class;
        when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();
        init();
    }

    public void init() {
        super.init();
        activityMessageHandlerRx = mock(Activity.class);
        DnpContextRx context = mock(DnpContextRx.class);
        ContextLogger logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        Headers headers = mock(Headers.class);
        eventHeaders = mock(EventHeadersImpl.class);
        MessageHeaders messageHeaders = mock(MessageHeaders.class);
        Mockito.when(context.headers()).thenReturn(headers);
        Mockito.when(context.headers().event()).thenReturn(eventHeaders);
        Mockito.when(context.headers().message()).thenReturn(messageHeaders);
        Mockito.when(context.headers().event().ownerId()).thenReturn(OWNER_ID_2);
        message = MPFBaseUtil.createMockActivityMessage(logger);
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);
        Mockito.when(messageHeaders.messageType()).thenReturn(message.getMessageType());
        PowerMockito.mockStatic(MPFErrorHandlingUtil.class);
        PowerMockito.when(MPFErrorHandlingUtil.handleMessageError(any(MPFIntermediateMessageV2.class), anyList(),
                        anyBoolean(), any(Throwable.class), any(MPFS3Helper.class), any(MPFS3Client.class)))
                .thenAnswer((Answer<Single<List<MPFPayloadBase>>>) invocationOnMock -> {
                    Object[] args = invocationOnMock.getArguments();
                    return Single.error((Throwable) args[3]);
                });
        Mockito.when(MPFErrorHandlingUtil.mpfRetryFunctionV2(any(ContextLogger.class))).thenCallRealMethod();
        Mockito.when(MPFErrorHandlingUtil.shouldFailImmediately(any(Throwable.class))).thenCallRealMethod();

        mpfS3Helper = mock(MPFS3Helper.class);
        try {
            whenNew(MPFS3Helper.class).withAnyArguments().thenReturn(mpfS3Helper);
        } catch (Exception e) {
            Assert.fail("MPFS3Helper initialization failed: " + Arrays.toString(e.getStackTrace()));
        }

        Mockito.when(mpfS3Helper.copyPresignedUrlsToMPFS3Location(anyList(), any(GenericTLObject.class), anyString(),
                        anyString(), anyString(), any(MPFS3Client.class)))
                .thenAnswer(invocation -> Single.just(io.vertx.core.json.Json.encode(invocation.getArgument(1))));
        Mockito.when(mpfS3Helper.generatePresignedUrlsFromMPFS3Location(anyList(), any(GenericTLObject.class),
                        anyString(), any(MPFS3Client.class)))
                .thenAnswer(invocation -> Single.just(io.vertx.core.json.Json.encode(invocation.getArgument(1))));

        Vertx vertx = mock(Vertx.class);
        JsonObject moduleConfig = mock(JsonObject.class);
        DnpMessageProcessorV2Builder messageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(activityMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(activityMessageHandlerRx));
        redisClient = RedisClientHolder.getInstance(vertx);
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
                        .withScanRecord(createScanRecord(disableTranslateActivityMessageHandlerRx));
        disableTranslateDnpActivityProcessorRx = new DnpActivityProcessorRxV2(disableMessageProcessorBuilder);
        disableTranslateDnpActivityProcessorRx = spy(disableTranslateDnpActivityProcessorRx);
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
    public void activityPositiveTest() {
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE);

        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("1231231");
        messagePayload.setName("LIBSDK");
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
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
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageContext()
                        .equals(message.getContext()));
    }

    @Test
    public void activityPositiveTest_legacyMessage() {
        Message legacyMessage = MPFBaseUtil.createMockLegacyMessage(message);
        MPFIntermediateMessageV2 legacyIntermediateMessage = new MPFIntermediateMessageV2(legacyMessage, contextReqs);
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE);

        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("1231231");
        messagePayload.setName("LIBSDK");
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(legacyIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:decider-service:v1"))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageProcessingId(),
                        legacyMessage.getMessageProcessingId()))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getS3MessageKey(),
                        legacyMessage.determineS3MessageKey()))
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getS3MessageFile(),
                        legacyMessage.getMessageProcessingId()))
                .assertValue(value -> ((Message) value.get(0)).getMessageProcessingStartedTime() ==
                        legacyMessage.getMessageProcessingStartedTime())
                .assertValue(value -> ((Message) value.get(0)).getStack()
                        .equals(legacyMessage.getStack()))
                .assertValue(value -> ((Message) value.get(0)).getS3Details().getRequestDetails().getRequestMessageContext()
                        .equals(legacyMessage.getContext()));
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
                .processMessage(mpfIntermediateMessage)
                .test()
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
                .assertValue(messages -> ((Message) messages.get(0)).getS3MessageKey()
                        .equals(message.getS3MessageKey()))
                .assertValue(messages -> ((Message) messages.get(0)).getS3Details().getRequestDetails()
                        .getRequestMessageContext().getHeaders().getContext().getOwnerId().equals(OWNER_ID_2));
    }

    @Test
    public void activityPositiveUpdatePayloadTest() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("presignedUrl");
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location")).get();

        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2()
                .withMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .withResponsePayload(originalPayload);
        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        when(mpfS3Helper.copyPresignedUrlsToMPFS3Location(anyList(), any(GenericTLObject.class),
                anyString(), anyString(), anyString(), any(MPFS3Client.class))).thenReturn(Single.just(updatedPayload));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> ((Message) value.get(0)).getPayload().equals(updatedPayload));

        verify(mpfS3Helper, atLeastOnce()).copyPresignedUrlsToMPFS3Location(anyList(), any(GenericTLObject.class),
                anyString(), anyString(), anyString(), any(MPFS3Client.class));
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

        dnpActivityProcessorRx
                .processMessage(new MPFIntermediateMessageV2(incomingMessage, contextReqs))
                .test()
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

        dnpActivityProcessorRx
                .processMessage(new MPFIntermediateMessageV2(incomingMessage, contextReqs))
                .test()
                .assertNoErrors()
                .assertValue(value -> value.size() == 0);
        verify(mpfS3Helper, never()).copyPresignedUrlsToMPFS3Location(anyList(), any(GenericTLObject.class),
                anyString(), anyString(), anyString(), any(MPFS3Client.class));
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
                .processMessage(mpfIntermediateMessage)
                .test()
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
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(disableTranslateActivityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        disableTranslateDnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getPayload(), k1));
    }

    @Test
    public void emptyMessageFailureTest() {
        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2();
        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx.processMessage(mpfIntermediateMessage)
                .test()
                .assertFailure(IllegalArgumentException.class);
    }

    @Test
    public void activityPresignedUrlFailureTest() {
        PresignedUrlTestClass originalPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("invalidPresignedUrl");

        TLActivityReturnV2 returnSuccess = new TLActivityReturnV2()
                .withMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE)
                .withResponsePayload(originalPayload);
        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        when(mpfS3Helper.copyPresignedUrlsToMPFS3Location(anyList(), any(GenericTLObject.class),
                anyString(), anyString(), anyString(), any(MPFS3Client.class)))
                .thenReturn(Single.error(new MPFBadRequestException("Failed to copy presigned url field")));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(MPFBadRequestException.class, "Failed to copy presigned url field");

        verify(mpfS3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(), any(GenericTLObject.class),
                anyString(), anyString(), anyString(), any(MPFS3Client.class));
        verify(activityMessageHandlerRx, times(1)).processMessage(any(), any());
        verifyStatic(MPFErrorHandlingUtil.class, times(1));
        MPFErrorHandlingUtil.handleMessageError(same(mpfIntermediateMessage), same(message.getStack()), anyBoolean(),
                any(MPFBadRequestException.class), any(MPFS3Helper.class), any(MPFS3Client.class));
    }

    @Test
    public void transientExceptionFailureTest() {
        try {
            Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                    .thenReturn(Single.error(new MPFRetryableException(new HashMap<>(), 503)));
            dnpActivityProcessorRx.processMessage(mpfIntermediateMessage).blockingGet();
            fail();
        } catch (Exception e) {
            Mockito.verify(activityMessageHandlerRx, times(EnvironmentUtils.getMessageRetries() + 1))
                    .processMessage(any(), any());
            assertTrue(e.getCause() instanceof MPFRetryableException);
        }
    }

//    @Test
//    public void testInitFromMessageWithPresignedUrls() {
//        PresignedUrlTestClass testPayload = MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location");
//        String updatedPayload = io.vertx.core.json.Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("pre-signed url"));
//        Mockito.when(mpfs3HelperImpl.generatePresignedUrlsFromMPFS3Location(anyList(), any(GenericTLObject.class), anyString(),
//                any(MPFS3Client.class))).thenReturn(Single.just(updatedPayload));
//        incomingMessage.setPayload(io.vertx.core.json.Json.encode(testPayload));
//        incomingMessage.setPayloadSchemaName(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME);
//        MessageAdapterV2Impl.createAdapter(vertx, incomingMessage,
//                        moduleContext, contextLogger, contextReqs, mpfs3Client)
//                .test()
//                .awaitCount(1)
//                .assertValue(messageAdapter ->
//                        ((Message) messageAdapter.getMessage()).getPayload().equals(updatedPayload));
//
//        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(anyString(), anyString(), anyString(),
//                anyLong(), any(MPFS3Client.class), any(ContextLogger.class));
//        ArgumentCaptor<List<String>> presignedUrlCaptor = ArgumentCaptor.forClass(List.class);
//        verify(mpfs3HelperImpl, times(1)).generatePresignedUrlsFromMPFS3Location(
//                presignedUrlCaptor.capture(), any(GenericTLObject.class), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME),
//                any(MPFS3Client.class));
//        assertTrue(presignedUrlCaptor.getValue()
//                .containsAll(MPFBaseUtil.getPresignedUrlTestClassFieldNames(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME)));
//    }
//
//    @Test
//    public void testInitFromErrorMessageWithPresignedUrls() {
//        String testPayload = io.vertx.core.json.Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location"));
//        String updatedPayload = io.vertx.core.json.Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("pre-signed url"));
//        incomingMessage.setPayload(io.vertx.core.json.Json.encode(new EnvironmentManagerMpfErrorPayloadV1()
//                .withData(new Data()
//                        .withInitiatingPayload(testPayload)
//                        .withInitiatingMessageType(DECIDER_MESSAGE_TYPE_PRESIGNED_URL))));
//        incomingMessage.setPayloadSchemaName(ERROR_MESSAGE_PAYLOAD_SCHEMA);
//        Mockito.when(mpfs3HelperImpl.generatePresignedUrlsFromMPFS3Location(anyList(), any(GenericTLObject.class), anyString(),
//                any(MPFS3Client.class))).thenReturn(Single.just(updatedPayload));
//
//        MessageAdapterV2Impl.createAdapter(vertx, incomingMessage, moduleContext, contextLogger, contextReqs, mpfs3Client)
//                .test()
//                .awaitCount(1)
//                .assertValue(messageAdapter -> io.vertx.core.json.Json.decodeValue(((Message) messageAdapter.getMessage()).getPayload(),
//                                EnvironmentManagerMpfErrorPayloadV1.class).getData().getInitiatingPayload()
//                        .equals(updatedPayload));
//
//        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(anyString(), anyString(), anyString(),
//                anyLong(), any(MPFS3Client.class), any(ContextLogger.class));
//        ArgumentCaptor<List<String>> presignedUrlCaptor = ArgumentCaptor.forClass(List.class);
//        verify(mpfs3HelperImpl, times(1)).generatePresignedUrlsFromMPFS3Location(
//                presignedUrlCaptor.capture(), any(GenericTLObject.class), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME),
//                any(MPFS3Client.class));
//        assertTrue(presignedUrlCaptor.getValue()
//                .containsAll(MPFBaseUtil.getPresignedUrlTestClassFieldNames(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME)));
//    }
//
//    @Test
//    public void testInitFromS3WithErrorMessage() {
//        String testPayload = io.vertx.core.json.Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpfS3Location"));
//        String updatedPayload = io.vertx.core.json.Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("pre-signed url"));
//        int numNestedErrorPayloads = 3;
//        Message mockErrorMessage = (Message) MPFBaseUtil.createMockErrorMessage(contextLogger)
//                .withPayload(createMockNestedErrorPayload(numNestedErrorPayloads, testPayload,
//                        DECIDER_MESSAGE_TYPE_PRESIGNED_URL));
//
//        Mockito.when(mpfs3HelperImpl.generatePresignedUrlsFromMPFS3Location(anyList(), any(GenericTLObject.class), anyString(),
//                any(MPFS3Client.class))).thenReturn(Single.just(updatedPayload));
//        incomingMessage.setPayload(null);
//        incomingMessage.setS3Details(null);
//        Mockito.when(mpfs3HelperImpl.getMPFMessageFromS3(anyString(), any(MPFS3Client.class), any(ContextLogger.class)))
//                .thenReturn(Single.just(io.vertx.core.json.Json.encode(mockErrorMessage)));
//        spiedMessageAdapter = spy((MessageAdapterV2Impl) MessageAdapterV2Impl.createAdapter(vertx, incomingMessage,
//                moduleContext, contextLogger, contextReqs, mpfs3Client).blockingGet());
//        try {
//            whenNew(MessageAdapterV2Impl.class).withAnyArguments().thenReturn(spiedMessageAdapter);
//        } catch (Exception ex) {
//            fail();
//        }
//
//        MessageAdapterV2Impl.createAdapter(vertx, incomingMessage,
//                        moduleContext, contextLogger, contextReqs, mpfs3Client)
//                .test()
//                .awaitCount(1)
//                .assertNoErrors()
//                .assertResult(spiedMessageAdapter)
//                .assertValue(messageAdapter -> getNestedInitiatingPayload(numNestedErrorPayloads,
//                        ((Message) messageAdapter.getMessage()).getPayload()).equals(updatedPayload));
//
//        verify(mpfs3HelperImpl, atLeastOnce()).getMPFMessageFromS3(anyString(), any(MPFS3Client.class),
//                any(ContextLogger.class));
//        ArgumentCaptor<List<String>> presignedUrlCaptor = ArgumentCaptor.forClass(List.class);
//        verify(mpfs3HelperImpl, atLeastOnce()).generatePresignedUrlsFromMPFS3Location(
//                presignedUrlCaptor.capture(), any(GenericTLObject.class), eq(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME),
//                any(MPFS3Client.class));
//        assertTrue(presignedUrlCaptor.getValue()
//                .containsAll(MPFBaseUtil.getPresignedUrlTestClassFieldNames(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME)));
//    }

    @Test
    public void permanentExceptionFailureTest() {
        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.error(new MessageProcessException("PERMANENT_ERROR_MESSAGE", new HashMap<>())));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(MessageProcessException.class, "PERMANENT_ERROR_MESSAGE");

        Mockito.verify(activityMessageHandlerRx, times(1))
                .processMessage(any(), any());
    }

    @Test
    public void handlerThrowExceptionFailureTest() {
        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        dnpActivityProcessorRx.processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(IllegalStateException.class, "Illegal State");

        Mockito.verify(activityMessageHandlerRx, times(1))
                .processMessage(any(), any());
    }

    @Test
    public void handlerErrorNoStack() {
        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        mpfIntermediateMessage.getMessage().setStack(Collections.emptyList());

        dnpActivityProcessorRx.processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(IllegalStateException.class,
                        "Illegal State");

        Mockito.verify(activityMessageHandlerRx, times(1))
                .processMessage(any(), any());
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
