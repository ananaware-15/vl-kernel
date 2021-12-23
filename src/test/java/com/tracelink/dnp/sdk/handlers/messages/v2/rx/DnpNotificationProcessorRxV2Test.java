/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLMessageErrorType;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLNotificationMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLNotificationReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MessagePayload;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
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

import java.util.List;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;

@PrepareForTest({
        JsonSchemaManager.class
})
@RunWith(PowerMockRunner.class)
public class DnpNotificationProcessorRxV2Test extends MPFTestBaseHelper {
    private volatile TLNotificationMessageHandlerRxV2<TLObject> notificationMessageHandlerRx;
    private volatile DnpNotificationProcessorRxV2 dnpNotificationProcessorRx;
    private volatile TLNotificationMessageHandlerRxV2<TLObject> disableTranslateNotificationMessageHandlerRx;
    private volatile DnpNotificationProcessorRxV2 disableTranslateDnpNotificationProcessorRx;
    private Message message;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";
    private DnpContextRx context = mock(DnpContextRx.class);
    private static ClassLoader classLoader;
    private static ModuleContext moduleContext;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DnpNotificationProcessorRxV2Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DnpNotificationProcessorRxV2Test.class);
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
        notificationMessageHandlerRx = mock(Notification.class);
        context = mock(DnpContextRx.class);
        ContextLogger logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        message = MPFBaseUtil.createMockNotificationMessage(logger);
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

        Vertx vertx = mock(Vertx.class);
        JsonObject moduleConfig = mock(JsonObject.class);
        DnpMessageProcessorV2Builder messageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(notificationMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp");
        dnpNotificationProcessorRx = new DnpNotificationProcessorRxV2(messageProcessorBuilder);
        dnpNotificationProcessorRx = spy(dnpNotificationProcessorRx);
        disableTranslateNotificationMessageHandlerRx = mock(DisableTranslateNotification.class);
        DnpMessageProcessorV2Builder disableTranslateProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(disableTranslateNotificationMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp");
        disableTranslateDnpNotificationProcessorRx = new DnpNotificationProcessorRxV2(disableTranslateProcessorBuilder);
        disableTranslateDnpNotificationProcessorRx = spy(disableTranslateDnpNotificationProcessorRx);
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
    public void notificationPositiveTest1() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        tlFactMessage.setMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE);
        tlFactMessage.setPayload(new MessagePayload());
        returnSuccess.setFactList(List.of(tlFactMessage));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
    }

    @Test
    public void notificationPositiveTest12() {

        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();

        TLRequestMessageV2 startProcessingMessage = new TLRequestMessageV2();
        startProcessingMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        startProcessingMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE);
        startProcessingMessage.setPayload(new MessagePayload());
        returnSuccess.setRequestList(List.of(startProcessingMessage));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
    }

    @Test
    public void notificationTranslatePositiveTest() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();

        TLRequestMessageV2 startProcessingMessage = new TLRequestMessageV2();
        startProcessingMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        startProcessingMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        startProcessingMessage.setPayload(messagePayload);
        returnSuccess.setRequestList(List.of(startProcessingMessage));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getPayload(), "hello apt"));

    }

    @Test
    public void disableTranslateFlagTest() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();

        TLRequestMessageV2 startProcessingMessage = new TLRequestMessageV2();
        startProcessingMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        startProcessingMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        startProcessingMessage.setPayload(messagePayload);
        returnSuccess.setRequestList(List.of(startProcessingMessage));

        Mockito.when(disableTranslateNotificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        disableTranslateDnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getPayload(), k1));

    }

    @Test
    public void invalidFactFailureTest() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLFactMessageV2 tlFactMessage = new TLFactMessageV2();
        returnSuccess.setFactList(List.of(tlFactMessage));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailure(MPFBadRequestException.class);
    }

    @Test
    public void invalidStartMessageProcessingFailureTest() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLRequestMessageV2 startProcessingMessage = new TLRequestMessageV2();
        returnSuccess.setRequestList(List.of(startProcessingMessage));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailure(MPFBadRequestException.class);
    }

    @Test
    public void invalidStartMessageProcessingFailureTest2() {
        TLNotificationReturnV2 returnSuccess = new TLNotificationReturnV2();
        TLRequestMessageV2 startProcessingMessage = new TLRequestMessageV2();
        startProcessingMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        startProcessingMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        startProcessingMessage.setPayload(new MessagePayload());
        returnSuccess.setRequestList(List.of(startProcessingMessage));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailure(MPFBadRequestException.class);
    }

    //TODO Uncomment after error handling is updated
//    @Test
//    public void transientExceptionFailureTest() {
//        TLNotificationMessageReturnError errorReturn = new TLNotificationMessageReturnError();
//        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
//        errorResponse.setType(TLMessageErrorType.TRANSIENT_ERROR);
//        errorResponse.setErrorInfo("TRANSIENT_ERROR_MESSAGE");
//        errorResponse.setErrorCode(503);
//        errorReturn.setErrorResponse(errorResponse);
//
//        try {
//            Mockito.when(notificationMessageHandlerRx.processMessage(any(), any(), any()))
//                    .then(Single.just(errorReturn));
//
//            dnpNotificationProcessorRx.processMessage(mpfIntermediateMessage).blockingGet();
//            Assert.fail("No exception thrown from a negative test");
//        } catch (Exception e) {
//            Mockito.verify(notificationMessageHandlerRx, times(5))
//                    .processMessage(any(), any(), any());
//            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
//        }
//    }
//
//    @Test
//    public void permanentExceptionFailureTest() {
//        TLNotificationMessageReturnError errorReturn = new TLNotificationMessageReturnError();
//        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
//        errorResponse.setType(TLMessageErrorType.PERMANENT_ERROR);
//        errorResponse.setErrorInfo("PERMANENT_ERROR_MESSAGE");
//        errorResponse.setErrorCode(400);
//        errorReturn.setErrorResponse(errorResponse);
//
//        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any(), any()))
//                .thenReturn(Single.just(errorReturn));
//
//        dnpNotificationProcessorRx
//                .processMessage(mpfIntermediateMessage)
//                .test()
//                .assertFailureAndMessage(MessageProcessException.class,
//                        "PERMANENT_ERROR_MESSAGE");
//
//        Mockito.verify(notificationMessageHandlerRx, times(1))
//                .processMessage(any(), any(), any());
//    }
//
//    @Test
//    public void permanentInfrastructureExceptionFailureTest() {
//        TLNotificationMessageReturnError errorReturn = new TLNotificationMessageReturnError();
//        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
//        errorResponse.setType(TLMessageErrorType.PERMANENT_INFRASTRUCTURE_ERROR);
//        errorResponse.setErrorInfo("PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");
//        errorResponse.setErrorCode(500);
//        errorReturn.setErrorResponse(errorResponse);
//
//        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any(), any()))
//                .thenReturn(Single.just(errorReturn));
//
//        dnpNotificationProcessorRx
//                .processMessage(mpfIntermediateMessage)
//                .test()
//                .assertFailureAndMessage(MessageProcessException.class,
//                        "PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");
//
//        Mockito.verify(notificationMessageHandlerRx, times(1))
//                .processMessage(any(), any(), any());
//    }

    @Test
    public void handlerThrowExceptionFailureTest() {
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(MessageProcessException.class, "Illegal State");

        Mockito.verify(notificationMessageHandlerRx, times(1))
                .processMessage(any(), any());
    }

    @TLMessageHandler(
            messageType = "app-name:notification:v1",
            messageService = "app-name:notification-service:v1"
    )
    public static class Notification implements TLNotificationMessageHandlerRxV2<TLObject> {

        @Override
        public Single<TLNotificationReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                             SingleMessage<TLObject> payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app-name:notification:v1",
            messageService = "app-name:notification-service:v1",
            disableTranslation = true
    )
    public static class DisableTranslateNotification implements TLNotificationMessageHandlerRxV2<TLObject> {

        @Override
        public Single<TLNotificationReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                                  SingleMessage<TLObject> payload) {
            return null;
        }
    }
}
