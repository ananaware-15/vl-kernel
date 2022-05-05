/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v1.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.handlers.messages.rx.TLActivityMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLActivityMessageReturn;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnError;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLMessageErrorType;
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
import io.reactivex.Single;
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
 * The class for DnpActivityProcessor
 */
@PrepareForTest({
        ClassLoader.class, RedisClientHolder.class,
        JsonSchemaManager.class
})
@RunWith(PowerMockRunner.class)
public class DnpActivityProcessorRxV1Test extends MPFTestBaseHelper {
    private volatile TLActivityMessageHandlerRx<TLObject> activityMessageHandlerRx;
    private volatile DnpActivityProcessorRxV1 dnpActivityProcessorRx;
    private volatile TLActivityMessageHandlerRx<TLObject> disableTranslateActivityMessageHandlerRx;
    private volatile DnpActivityProcessorRxV1 disableTranslateDnpActivityProcessorRx;
    private MessageInternal messageInternal;
    private MPFIntermediateMessageV1 mpfIntermediateMessage;
    private DnpContextRx context = mock(DnpContextRx.class);
    private EventHeaders eventHeaders;
    private Headers headers;
    private MPFContext mpfContext = mock(MPFContext.class);
    private static ClassLoader classLoader;
    private static ModuleContext moduleContext;
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DnpActivityProcessorRxV1Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DnpActivityProcessorRxV1Test.class);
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
        activityMessageHandlerRx = mock(Activity.class);
        context = mock(DnpContextRx.class);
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
                        .withMessageHandler(activityMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(activityMessageHandlerRx));
        redisClient = RedisClientHolder.getInstance(vertx);
        dnpActivityProcessorRx = new DnpActivityProcessorRxV1(messageProcessorBuilder);
        dnpActivityProcessorRx = spy(dnpActivityProcessorRx);
        disableTranslateActivityMessageHandlerRx = mock(DisableTranslateActivity.class);
        DnpMessageProcessorV1Builder disableMessageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(disableTranslateActivityMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(disableTranslateActivityMessageHandlerRx));
        disableTranslateDnpActivityProcessorRx = new DnpActivityProcessorRxV1(disableMessageProcessorBuilder);
        disableTranslateDnpActivityProcessorRx = spy(disableTranslateDnpActivityProcessorRx);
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
    public void activityTranslatePositiveTestV2() {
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

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((MessageInternal) value.get(0)).getPayload(),"hello apt"));
    }

    @Test
    public void disableTranslateFlagTestV2() {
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

        Mockito.when(disableTranslateActivityMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        disableTranslateDnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((MessageInternal) value.get(0)).getPayload(), k1));
    }

    @Test
    public void activityPositiveTest() {

        TLActivityMessageReturnSuccess returnSuccess = new TLActivityMessageReturnSuccess();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);

        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId("1231231");
        messagePayload.setName("LIBSDK");
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
    }

    @Test
    public void activityTranslatePositiveTest() {
        TLActivityMessageReturnSuccess returnSuccess = new TLActivityMessageReturnSuccess();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((MessageInternal) value.get(0)).getPayload(), "hello apt"));
    }

    @Test
    public void disableTranslateFlagTest() {
        TLActivityMessageReturnSuccess returnSuccess = new TLActivityMessageReturnSuccess();
        returnSuccess.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        returnSuccess.setResponsePayload(messagePayload);

        Mockito.when(disableTranslateActivityMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        disableTranslateDnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((MessageInternal) value.get(0)).getPayload(), k1));
    }

    @Test
    public void emptyMessageFailureTest() {
        TLActivityMessageReturnSuccess returnSuccess = new TLActivityMessageReturnSuccess();
        Mockito.when(activityMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailure(MPFBadRequestException.class);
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
            Mockito.when(activityMessageHandlerRx.processMessage(any(), any(), any()))
                    .thenReturn(Single.just(errorReturn));

            dnpActivityProcessorRx.processMessage(mpfIntermediateMessage).blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(activityMessageHandlerRx, times(EnvironmentUtils.getMessageRetries()))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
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

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(errorReturn));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(MessageProcessException.class,
                        "PERMANENT_ERROR_MESSAGE");

        Mockito.verify(activityMessageHandlerRx, times(1))
                .processMessage(any(), any(), any());
    }

    @Test
    public void permanentInfrastructureExceptionFailureTest() {
        TLActivityMessageReturnError errorReturn = new TLActivityMessageReturnError();
        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
        errorResponse.setType(TLMessageErrorType.PERMANENT_INFRASTRUCTURE_ERROR);
        errorResponse.setErrorInfo("PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");
        errorResponse.setErrorCode(500);
        errorReturn.setErrorResponse(errorResponse);

        Mockito.when(activityMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(errorReturn));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(MessageProcessException.class,
                        "PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");

        Mockito.verify(activityMessageHandlerRx, times(1))
                .processMessage(any(), any(), any());
    }

    @Test
    public void handlerThrowExceptionFailureTest() {


        Mockito.when(activityMessageHandlerRx.processMessage(any(), any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        dnpActivityProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(MessageProcessException.class,
                        "Illegal State");

        Mockito.verify(activityMessageHandlerRx, times(1))
                .processMessage(any(), any(), any());
    }

    @TLMessageHandler(
            messageType = "app-name:activity:v1",
            messageService = "app-name:activity-service:v1"
    )
    public static class Activity extends TLActivityMessageHandlerRx<TLObject> {

        @Override
        public Single<TLActivityMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext,
                                                              TLObject payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app-name:activity:v1",
            messageService = "app-name:activity-service:v1",
            disableTranslation = true
    )
    public static class DisableTranslateActivity extends TLActivityMessageHandlerRx<TLObject> {

        @Override
        public Single<TLActivityMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext,
                                                              TLObject payload) {
            return null;
        }
    }
}
