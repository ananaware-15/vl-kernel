/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLActivityMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLActivityReturnV2;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MessagePayload;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.utils.parser.JsonObject;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.testcontainers.shaded.org.apache.commons.lang.StringUtils;

import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;

@PrepareForTest({
        ClassLoader.class, RedisClientHolder.class,
        JsonSchemaManager.class
})
@RunWith(PowerMockRunner.class)
public class DnpActivityProcessorRxV2Test extends MPFTestBaseHelper {
    private volatile TLActivityMessageHandlerRxV2<TLObject> activityMessageHandlerRx;
    private volatile DnpActivityProcessorRxV2 dnpActivityProcessorRx;
    private volatile TLActivityMessageHandlerRxV2<TLObject> disableTranslateActivityMessageHandlerRx;
    private volatile DnpActivityProcessorRxV2 disableTranslateDnpActivityProcessorRx;
    private Message message;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private DnpContextRx context = mock(DnpContextRx.class);
    private static ClassLoader classLoader;
    private static ModuleContext moduleContext;
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";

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
        ContextLogger logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        message = MPFBaseUtil.createMockActivityMessage(logger);
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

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
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:activity-service:v1"));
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

    //TODO Uncomment after error handling is updated
//    @Test
//    public void transientExceptionFailureTest() {
//        TLActivityMessageReturnError errorReturn = new TLActivityMessageReturnError();
//        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
//        errorResponse.setType(TLMessageErrorType.TRANSIENT_ERROR);
//        errorResponse.setErrorInfo("TRANSIENT_ERROR_MESSAGE");
//        errorResponse.setErrorCode(503);
//        errorReturn.setErrorResponse(errorResponse);
//
//        try {
//            Mockito.when(activityMessageHandlerRx.processMessage(any(), any(), any()))
//                    .thenReturn(Single.just(errorReturn));
//
//            dnpActivityProcessorRx.processMessage(mpfIntermediateMessage).blockingGet();
//            Assert.fail("No exception thrown from a negative test");
//        } catch (Exception e) {
//            Mockito.verify(activityMessageHandlerRx, times(5))
//                    .processMessage(any(), any(), any());
//            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
//        }
//    }
//
//    @Test
//    public void permanentExceptionFailureTest() {
//        TLActivityMessageReturnError errorReturn = new TLActivityMessageReturnError();
//        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
//        errorResponse.setType(TLMessageErrorType.PERMANENT_ERROR);
//        errorResponse.setErrorInfo("PERMANENT_ERROR_MESSAGE");
//        errorResponse.setErrorCode(400);
//        errorReturn.setErrorResponse(errorResponse);
//
//        Mockito.when(activityMessageHandlerRx.processMessage(any(), any(), any()))
//                .thenReturn(Single.just(errorReturn));
//
//        dnpActivityProcessorRx
//                .processMessage(mpfIntermediateMessage)
//                .test()
//                .assertFailureAndMessage(MessageProcessException.class,
//                        "PERMANENT_ERROR_MESSAGE");
//
//        Mockito.verify(activityMessageHandlerRx, times(1))
//                .processMessage(any(), any(), any());
//    }
//
//    @Test
//    public void permanentInfrastructureExceptionFailureTest() {
//        TLActivityMessageReturnError errorReturn = new TLActivityMessageReturnError();
//        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
//        errorResponse.setType(TLMessageErrorType.PERMANENT_INFRASTRUCTURE_ERROR);
//        errorResponse.setErrorInfo("PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");
//        errorResponse.setErrorCode(500);
//        errorReturn.setErrorResponse(errorResponse);
//
//        Mockito.when(activityMessageHandlerRx.processMessage(any(), any(), any()))
//                .thenReturn(Single.just(errorReturn));
//
//        dnpActivityProcessorRx
//                .processMessage(mpfIntermediateMessage)
//                .test()
//                .assertFailureAndMessage(MessageProcessException.class,
//                        "PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");
//
//        Mockito.verify(activityMessageHandlerRx, times(1))
//                .processMessage(any(), any(), any());
//    }

    @Test
    public void handlerThrowExceptionFailureTest() {


        Mockito.when(activityMessageHandlerRx.processMessage(any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        dnpActivityProcessorRx.processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(MessageProcessException.class,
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
