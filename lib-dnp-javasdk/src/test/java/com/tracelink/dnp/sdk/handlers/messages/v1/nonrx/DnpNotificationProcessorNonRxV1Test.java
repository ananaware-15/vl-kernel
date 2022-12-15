/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v1.nonrx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.handlers.messages.TLNotificationMessageHandler;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLMessageErrorType;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnError;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLStartProcessingMessage;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.EventHeadersImpl;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MessagePayload;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.utils.parser.JsonObject;

import io.reactivex.Completable;
import io.vertx.reactivex.core.Vertx;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.testcontainers.shaded.org.apache.commons.lang.StringUtils;

import java.util.List;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;

/**
 * The test class for DnpNotificationProcessor
 */
@PrepareForTest({
        JsonSchemaManager.class
})
@RunWith(PowerMockRunner.class)
public class DnpNotificationProcessorNonRxV1Test extends MPFTestBaseHelper {
    private volatile TLNotificationMessageHandler<TLObject> notificationMessageHandler;
    private volatile DnpNotificationProcessorNonRxV1 dnpNotificationProcessor;
    private volatile TLNotificationMessageHandler<TLObject> disableTranslateNotificationMessageHandler;
    private volatile DnpNotificationProcessorNonRxV1 disableTranslateDnpNotificationProcessor;
    private MessageInternal messageInternal;
    private MPFIntermediateMessageV1 mpfIntermediateMessage;
    private DnpContext context = mock(DnpContext.class);
    private Headers headers;
    private EventHeaders eventHeaders;
    private MPFContext mpfContext = mock(MPFContext.class);
    private static ClassLoader classLoader;
    private static ModuleContext moduleContext;
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DnpNotificationProcessorNonRxV1Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DnpNotificationProcessorNonRxV1Test.class);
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

    @Before
    public void init() {
        super.init();
        notificationMessageHandler = mock(Notification.class);
        context = mock(DnpContext.class);
        headers = mock(Headers.class);
        eventHeaders = (EventHeaders) mock(EventHeadersImpl.class);
        Mockito.when(context.headers()).thenReturn(headers);
        Mockito.when(context.headers().event()).thenReturn(eventHeaders);
        ContextLogger logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        messageInternal = MPFBaseUtil.createMockActivityRequestMessageInternal(logger);
        MPFContext mpfContext = mock(MPFContext.class);
        Mockito.when(mpfContext.inputMessageType()).thenReturn("debug:unit-test:v1");
        mpfIntermediateMessage = new MPFIntermediateMessageV1(messageInternal, mpfContext, contextReqs);

        Vertx vertx = mock(Vertx.class);
        JsonObject moduleConfig = mock(JsonObject.class);
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(notificationMessageHandler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(notificationMessageHandler));
        redisClient = RedisClientHolder.getInstance(vertx);
        dnpNotificationProcessor = new DnpNotificationProcessorNonRxV1(messageProcessorBuilder);
        dnpNotificationProcessor = spy(dnpNotificationProcessor);
        disableTranslateNotificationMessageHandler = mock(DisableTranslateNotification.class);
        DnpMessageProcessorV1Builder disableTranslateProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(disableTranslateNotificationMessageHandler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(disableTranslateNotificationMessageHandler));
        disableTranslateDnpNotificationProcessor = new DnpNotificationProcessorNonRxV1(
                disableTranslateProcessorBuilder);
        disableTranslateDnpNotificationProcessor = spy(disableTranslateDnpNotificationProcessor);
        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());
        initTLBuilderMock(context, mpfIntermediateMessage);
        initTranslationMocks(messageInternal, context, logger);
    }

    @After
    public void clean() {

    }

    @Test
    public void notificationPositiveTest1() {

        TLNotificationMessageReturnSuccess returnSuccess = new TLNotificationMessageReturnSuccess();
        TLFactMessage tlFactMessage = new TLFactMessage();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        tlFactMessage.setPayload(new MessagePayload());
        returnSuccess.setFacts(List.of(tlFactMessage));

        Mockito.when(notificationMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);

        dnpNotificationProcessor
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
    }

    @Test
    public void deciderTranslatePositiveTestV2() throws InterruptedException {
        ContextLogger logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        initTranslationMocksV2(messageInternal, context, logger);
        TLNotificationMessageReturnSuccess returnSuccess = new TLNotificationMessageReturnSuccess();
        TLFactMessage tlFactMessage = new TLFactMessage();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        tlFactMessage.setPayload(messagePayload);
        returnSuccess.setFacts(List.of(tlFactMessage));
        Mockito.when(notificationMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);
        dnpNotificationProcessor
                .processMessage(mpfIntermediateMessage).test()
                .await()
                .assertValue(value -> StringUtils.contains(((MessageInternal) value.get(0)).getPayload(),"hello apt"));
    }

    @Test
    public void disableTranslateFlagTestV2() throws InterruptedException {
        ContextLogger logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        initTranslationMocksV2(messageInternal, context, logger);
        TLNotificationMessageReturnSuccess returnSuccess = new TLNotificationMessageReturnSuccess();
        TLFactMessage tlFactMessage = new TLFactMessage();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        tlFactMessage.setPayload(messagePayload);
        returnSuccess.setFacts(List.of(tlFactMessage));
        Mockito.when(disableTranslateNotificationMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);
        disableTranslateDnpNotificationProcessor
                .processMessage(mpfIntermediateMessage).test()
                .await()
                .assertValue(value -> StringUtils.contains(((MessageInternal) value.get(0)).getPayload(), k1));
    }

    @Test
    public void deciderTranslatePositiveTest() throws InterruptedException {
        TLNotificationMessageReturnSuccess returnSuccess = new TLNotificationMessageReturnSuccess();
        TLFactMessage tlFactMessage = new TLFactMessage();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        tlFactMessage.setPayload(messagePayload);
        returnSuccess.setFacts(List.of(tlFactMessage));
        Mockito.when(notificationMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);
        dnpNotificationProcessor
                .processMessage(mpfIntermediateMessage).test()
                .await()
                .assertValue(value -> StringUtils.contains(((MessageInternal) value.get(0)).getPayload(),
                        "hello apt"));
    }

    @Test
    public void disableTranslateFlagTest() throws InterruptedException {
        TLNotificationMessageReturnSuccess returnSuccess = new TLNotificationMessageReturnSuccess();
        TLFactMessage tlFactMessage = new TLFactMessage();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        tlFactMessage.setPayload(messagePayload);
        returnSuccess.setFacts(List.of(tlFactMessage));
        Mockito.when(disableTranslateNotificationMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);
        disableTranslateDnpNotificationProcessor
                .processMessage(mpfIntermediateMessage).test()
                .await()
                .assertValue(value -> StringUtils.contains(((MessageInternal) value.get(0)).getPayload(), k1));
    }

    @Test
    public void notificationPositiveTest12() {

        TLNotificationMessageReturnSuccess returnSuccess = new TLNotificationMessageReturnSuccess();

        TLStartProcessingMessage startProcessingMessage = new TLStartProcessingMessage();
        startProcessingMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        startProcessingMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE);
        startProcessingMessage.setPayload(new MessagePayload());
        returnSuccess.setStartProcessingMessages(List.of(startProcessingMessage));

        Mockito.when(notificationMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);

        dnpNotificationProcessor
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
    }

    @Test
    public void invalidFactFailureTest() {
        TLNotificationMessageReturnSuccess returnSuccess = new TLNotificationMessageReturnSuccess();
        TLFactMessage tlFactMessage = new TLFactMessage();
        returnSuccess.setFacts(List.of(tlFactMessage));

        try {
            Mockito.when(notificationMessageHandler.processMessage(any(), any(), any()))
                    .thenReturn(returnSuccess);

            dnpNotificationProcessor.processMessage(mpfIntermediateMessage).blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(notificationMessageHandler, times(1))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MPFBadRequestException);
        }
    }

    @Test
    public void invalidStartMessageProcessingFailureTest() {
        TLNotificationMessageReturnSuccess returnSuccess = new TLNotificationMessageReturnSuccess();
        TLStartProcessingMessage startProcessingMessage = new TLStartProcessingMessage();
        returnSuccess.setStartProcessingMessages(List.of(startProcessingMessage));

        try {
            Mockito.when(notificationMessageHandler.processMessage(any(), any(), any()))
                    .thenReturn(returnSuccess);

            dnpNotificationProcessor.processMessage(mpfIntermediateMessage).blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(notificationMessageHandler, times(1))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MPFBadRequestException);
        }
    }

    @Test
    public void invalidStartMessageProcessingFailureTest2() {
        TLNotificationMessageReturnSuccess returnSuccess = new TLNotificationMessageReturnSuccess();
        TLStartProcessingMessage startProcessingMessage = new TLStartProcessingMessage();
        startProcessingMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        startProcessingMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        startProcessingMessage.setPayload(new MessagePayload());
        returnSuccess.setStartProcessingMessages(List.of(startProcessingMessage));

        try {
            Mockito.when(notificationMessageHandler.processMessage(any(), any(), any()))
                    .thenReturn(returnSuccess);

            dnpNotificationProcessor.processMessage(mpfIntermediateMessage).blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(notificationMessageHandler, times(1))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MPFBadRequestException);
        }
    }

    @Test
    public void transientExceptionFailureTest() {
        TLNotificationMessageReturnError errorReturn = new TLNotificationMessageReturnError();
        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
        errorResponse.setType(TLMessageErrorType.TRANSIENT_ERROR);
        errorResponse.setErrorInfo("TRANSIENT_ERROR_MESSAGE");
        errorResponse.setErrorCode(503);
        errorReturn.setErrorResponse(errorResponse);

        try {
            Mockito.when(notificationMessageHandler.processMessage(any(), any(), any()))
                    .thenReturn(errorReturn);

            dnpNotificationProcessor.processMessage(mpfIntermediateMessage).blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(notificationMessageHandler, times(EnvironmentUtils.getMessageRetries()))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
            Assert.assertEquals(e.getCause().getMessage(), "TRANSIENT_ERROR_MESSAGE");
        }
    }

    @Test
    public void permanentExceptionFailureTest() {
        TLNotificationMessageReturnError errorReturn = new TLNotificationMessageReturnError();
        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
        errorResponse.setType(TLMessageErrorType.PERMANENT_ERROR);
        errorResponse.setErrorInfo("PERMANENT_ERROR_MESSAGE");
        errorResponse.setErrorCode(400);
        errorReturn.setErrorResponse(errorResponse);

        try {
            Mockito.when(notificationMessageHandler.processMessage(any(), any(), any()))
                    .thenReturn(errorReturn);

            dnpNotificationProcessor.processMessage(mpfIntermediateMessage).blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(notificationMessageHandler, times(1))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
            Assert.assertEquals(e.getCause().getMessage(), "PERMANENT_ERROR_MESSAGE");
        }
    }

    @Test
    public void permanentInfrastructureExceptionFailureTest() {
        TLNotificationMessageReturnError errorReturn = new TLNotificationMessageReturnError();
        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
        errorResponse.setType(TLMessageErrorType.PERMANENT_INFRASTRUCTURE_ERROR);
        errorResponse.setErrorInfo("PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");
        errorResponse.setErrorCode(500);
        errorReturn.setErrorResponse(errorResponse);

        try {
            Mockito.when(notificationMessageHandler.processMessage(any(), any(), any()))
                    .thenReturn(errorReturn);

            dnpNotificationProcessor.processMessage(mpfIntermediateMessage).blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(notificationMessageHandler, times(1))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
            Assert.assertEquals(e.getCause().getMessage(), "PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");
        }
    }

    @Test
    public void handlerThrowExceptionFailureTest() {

        try {
            Mockito.when(notificationMessageHandler.processMessage(any(), any(), any()))
                    .thenThrow(new IllegalStateException("Illegal State"));

            dnpNotificationProcessor.processMessage(mpfIntermediateMessage).blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(notificationMessageHandler, times(1))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
            Assert.assertEquals(e.getCause().getMessage(), "Illegal State");
        }
    }

    @TLMessageHandler(
            messageType = "app-name:notification:v1",
            messageService = "app-name:notification-service:v1"
    )
    public static class Notification extends TLNotificationMessageHandler<TLObject> {

        @Override
        public TLNotificationMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext,
                                                          TLObject payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app-name:notification:v1",
            messageService = "app-name:notification-service:v1",
            disableTranslation = true
    )
    public static class DisableTranslateNotification extends TLNotificationMessageHandler<TLObject> {

        @Override
        public TLNotificationMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext,
                                                          TLObject payload) {
            return null;
        }
    }
}
