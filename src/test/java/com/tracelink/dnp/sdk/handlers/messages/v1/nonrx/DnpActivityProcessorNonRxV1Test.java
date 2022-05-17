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
import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.api.messages.TLActivityMessageReturn;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnError;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLMessageErrorType;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.CoreHeadersImpl;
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

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;

/**
 * The test class for DnpActivityProcessor
 */
@PrepareForTest({
        JsonSchemaManager.class
})
@RunWith(PowerMockRunner.class)
public class DnpActivityProcessorNonRxV1Test extends MPFTestBaseHelper {
    private volatile TLActivityMessageHandler<TLObject> activityMessageHandler;
    private volatile TLActivityMessageHandler<TLObject> disableTranslateActivityMessageHandler;
    private volatile DnpActivityProcessorNonRxV1 disableTranslateDnpActivityProcessorRx;
    private volatile DnpActivityProcessorNonRxV1 dnpActivityProcessorRx;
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
        System.out.println("**** Begin Test " + DnpActivityProcessorNonRxV1Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DnpActivityProcessorNonRxV1Test.class);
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
        activityMessageHandler = mock(Activity.class);
        context = mock(DnpContext.class);
        ContextLogger logger = mock(ContextLogger.class);
        headers = mock(Headers.class);
        eventHeaders = (EventHeaders) mock(EventHeadersImpl.class);
        Mockito.when(context.headers()).thenReturn(headers);
        Mockito.when(context.headers().event()).thenReturn(eventHeaders);
        Mockito.when(context.log()).thenReturn(logger);
        messageInternal = MPFBaseUtil.createMockActivityRequestMessageInternal(logger);
        MPFContext mpfContext = mock(MPFContext.class);
        Mockito.when(mpfContext.inputMessageType()).thenReturn("debug:unit-test:v1");
        mpfIntermediateMessage = new MPFIntermediateMessageV1(messageInternal, mpfContext, contextReqs);
        Vertx vertx = mock(Vertx.class);
        JsonObject moduleConfig = mock(JsonObject.class);
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(activityMessageHandler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(activityMessageHandler));
        dnpActivityProcessorRx = spy(new DnpActivityProcessorNonRxV1(messageProcessorBuilder));
        disableTranslateActivityMessageHandler = mock(DisableTranslateActivity.class);
        DnpMessageProcessorV1Builder disableMessageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(disableTranslateActivityMessageHandler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(disableTranslateActivityMessageHandler));
        disableTranslateDnpActivityProcessorRx = new DnpActivityProcessorNonRxV1(disableMessageProcessorBuilder);
        disableTranslateDnpActivityProcessorRx = spy(disableTranslateDnpActivityProcessorRx);
        redisClient = RedisClientHolder.getInstance(vertx);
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
    public void activityPositiveTest() {

        TLActivityMessageReturnSuccess returnSuccess = new TLActivityMessageReturnSuccess();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        returnSuccess.setResponsePayload(new MessagePayload());

        Mockito.when(activityMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
    }

    @Test
    public void activityTranslatePositiveTest() throws InterruptedException {
        TLActivityMessageReturnSuccess returnSuccess = new TLActivityMessageReturnSuccess();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(activityMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);
        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage).test()
                .await()
                .assertValue(value -> StringUtils.contains(((MessageInternal) value.get(0)).getPayload(),
                        "hello apt"));

    }

    @Test
    public void disableTranslateFlagTest() throws InterruptedException {
        TLActivityMessageReturnSuccess returnSuccess = new TLActivityMessageReturnSuccess();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(disableTranslateActivityMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);
        disableTranslateDnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage).test()
                .await()
                .assertValue(value -> StringUtils.contains(((MessageInternal) value.get(0)).getPayload(), k1));
    }


    @Test
    public void activityTranslatePositiveTestV2() throws InterruptedException {
        ContextLogger logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        initTranslationMocksV2(messageInternal, context, logger);
        TLActivityMessageReturnSuccess returnSuccess = new TLActivityMessageReturnSuccess();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(activityMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);
        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage).test()
                .await()
                .assertValue(value -> StringUtils.contains(((MessageInternal) value.get(0)).getPayload(),"hello apt"));

    }

    @Test
    public void disableTranslateFlagTestV2() throws InterruptedException {
        ContextLogger logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        initTranslationMocksV2(messageInternal, context, logger);
        TLActivityMessageReturnSuccess returnSuccess = new TLActivityMessageReturnSuccess();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(disableTranslateActivityMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);
        disableTranslateDnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage).test()
                .await()
                .assertValue(value -> StringUtils.contains(((MessageInternal) value.get(0)).getPayload(), k1));
    }

    @Test
    public void emptyMessageFailureTest() {
        TLActivityMessageReturnSuccess returnSuccess = new TLActivityMessageReturnSuccess();
        Mockito.when(activityMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);
        try {
            dnpActivityProcessorRx
                    .processMessage(mpfIntermediateMessage)
                    .blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(activityMessageHandler, times(1))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MPFBadRequestException);
            Assert.assertEquals(e.getCause().getMessage(),
                    "Invalid TLActivityMessageReturnSuccess, message type or payload is empty");
        }
    }


    @Test
    public void transientExceptionFailureTest() {
        TLActivityMessageReturnError errorReturn = new TLActivityMessageReturnError();
        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
        errorResponse.setType(TLMessageErrorType.TRANSIENT_ERROR);
        errorResponse.setErrorInfo("TRANSIENT_ERROR_MESSAGE");
        errorResponse.setErrorCode(503);
        errorReturn.setErrorResponse(errorResponse);

        try {
            Mockito.when(activityMessageHandler.processMessage(any(), any(), any()))
                    .thenReturn(errorReturn);

            dnpActivityProcessorRx.processMessage(mpfIntermediateMessage).blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(activityMessageHandler, times(EnvironmentUtils.getMessageRetries()))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
            Assert.assertEquals(e.getCause().getMessage(), "TRANSIENT_ERROR_MESSAGE");
        }
    }

    @Test
    public void permanentExceptionFailureTest() {
        TLActivityMessageReturnError errorReturn = new TLActivityMessageReturnError();
        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
        errorResponse.setType(TLMessageErrorType.PERMANENT_ERROR);
        errorResponse.setErrorInfo("PERMANENT_ERROR_MESSAGE");
        errorResponse.setErrorCode(400);
        errorReturn.setErrorResponse(errorResponse);

        Mockito.when(activityMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(errorReturn);

        try {
            dnpActivityProcessorRx
                    .processMessage(mpfIntermediateMessage)
                    .blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(activityMessageHandler, times(1))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
            Assert.assertEquals(e.getCause().getMessage(), "PERMANENT_ERROR_MESSAGE");
        }
    }

    @Test
    public void permanentInfrastructureExceptionFailureTest() {
        TLActivityMessageReturnError errorReturn = new TLActivityMessageReturnError();
        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
        errorResponse.setType(TLMessageErrorType.PERMANENT_INFRASTRUCTURE_ERROR);
        errorResponse.setErrorInfo("PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");
        errorResponse.setErrorCode(500);
        errorReturn.setErrorResponse(errorResponse);

        Mockito.when(activityMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(errorReturn);

        try {
            dnpActivityProcessorRx
                    .processMessage(mpfIntermediateMessage)
                    .blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(activityMessageHandler, times(1))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
            Assert.assertEquals(e.getCause().getMessage(), "PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");
        }
    }

    @Test
    public void handlerThrowExceptionFailureTest() {


        Mockito.when(activityMessageHandler.processMessage(any(), any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        try {
            dnpActivityProcessorRx
                    .processMessage(mpfIntermediateMessage)
                    .blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(activityMessageHandler, times(1))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
            Assert.assertEquals(e.getCause().getMessage(), "Illegal State");
        }
    }

    @TLMessageHandler(
            messageType = "app-name:activity:v1",
            messageService = "app-name:activity-service:v1"
    )
    public static class Activity extends TLActivityMessageHandler<TLObject> {

        @Override
        public TLActivityMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext, TLObject payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app-name:activity:v1",
            messageService = "app-name:activity-service:v1",
            disableTranslation = true
    )
    public static class DisableTranslateActivity extends TLActivityMessageHandler<TLObject> {

        @Override
        public TLActivityMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext, TLObject payload) {
            return null;
        }
    }
}
