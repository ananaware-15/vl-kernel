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
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;

@PrepareForTest({
        JsonSchemaManager.class
})
@RunWith(PowerMockRunner.class)
public class DnpDeciderProcessorRxV2Test extends MPFTestBaseHelper {
    private volatile TLDeciderMessageHandlerRxV2<SingleMessage<TLObject>> deciderMessageHandlerRx;
    private volatile DnpDeciderProcessorRxV2 dnpDeciderProcessorRx;
    private volatile TLDeciderMessageHandlerRxV2<SingleMessage<TLObject>> disableTranslateDeciderMessageHandlerRx;
    private volatile DnpDeciderProcessorRxV2 disableTranslateDnpDeciderProcessorRx;
    private Message message;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private DnpContextRx context = mock(DnpContextRx.class);
    private static ClassLoader classLoader;
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";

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
        deciderMessageHandlerRx = mock(Decider.class);
        context = mock(DnpContextRx.class);
        ContextLogger logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        message = MPFBaseUtil.createMockDeciderMessage(logger);
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);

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
        dnpDeciderProcessorRx = spy(dnpDeciderProcessorRx);
        disableTranslateDeciderMessageHandlerRx = mock(DisableTranslateDecider.class);
        DnpMessageProcessorV2Builder disableTranslateProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(disableTranslateDeciderMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(disableTranslateDeciderMessageHandlerRx));
        disableTranslateDnpDeciderProcessorRx = new DnpDeciderProcessorRxV2(disableTranslateProcessorBuilder);
        disableTranslateDnpDeciderProcessorRx = spy(disableTranslateDnpDeciderProcessorRx);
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
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getStack().get(2).getMessageService(), "app-name:activity-service:v1"));
    }

    @Test
    public void deciderResponseTest() {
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
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getMessageService(), "app-name:decider-service-one:v1"))
                .assertValue(value -> ((Message) value.get(0)).getStack().size() == 1);
    }

    @Test
    public void deciderResponseEmptyTest() {
        TLDeciderReturnV2 returnSuccess = new TLDeciderReturnV2();
        returnSuccess.setActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);
        returnSuccess.withRequest(new TLRequestMessageV2());

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> value.size() == 0);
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
                .assertNoErrors()
                .assertValue(value -> value.size() == 0);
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
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((Message) value.get(0)).getPayload(), "hello apt"));
    }

    @Test
    public void disableTranslateFlagTest() {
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

        disableTranslateDnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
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
                .assertFailure(MPFBadRequestException.class);
    }

    //TODO Uncomment after error handling is updated
//    @Test
//    public void transientExceptionFailureTest() throws Exception {
//        TLDeciderMessageReturnError errorReturn = new TLDeciderMessageReturnError();
//        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
//        errorResponse.setType(TLMessageErrorType.TRANSIENT_ERROR);
//        errorResponse.setErrorInfo("TRANSIENT_ERROR_MESSAGE");
//        errorResponse.setErrorCode(503);
//        errorReturn.setErrorResponse(errorResponse);
//
//        try {
//            Mockito.when(deciderMessageHandlerRx.processMessage(any(), any(), any()))
//                    .thenReturn(Single.just(errorReturn));
//
//            dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage).blockingGet();
//            Assert.fail("No exception thrown from a negative test");
//        } catch (Exception e) {
//            Mockito.verify(deciderMessageHandlerRx, times(5))
//                    .processMessage(any(), any(), any());
//            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
//        }
//    }
//
//    @Test
//    public void permanentExceptionFailureTest() {
//        TLDeciderMessageReturnError errorReturn = new TLDeciderMessageReturnError();
//        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
//        errorResponse.setType(TLMessageErrorType.PERMANENT_ERROR);
//        errorResponse.setErrorInfo("PERMANENT_ERROR_MESSAGE");
//        errorResponse.setErrorCode(400);
//        errorReturn.setErrorResponse(errorResponse);
//
//        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any(), any()))
//                .thenReturn(Single.just(errorReturn));
//
//        dnpDeciderProcessorRx
//                .processMessage(mpfIntermediateMessage)
//                .test()
//                .assertFailureAndMessage(MessageProcessException.class,
//                        "PERMANENT_ERROR_MESSAGE");
//
//        Mockito.verify(deciderMessageHandlerRx, times(1))
//                .processMessage(any(), any(), any());
//    }
//
//    @Test
//    public void permanentInfrastructureExceptionFailureTest() {
//        TLDeciderMessageReturnError errorReturn = new TLDeciderMessageReturnError();
//        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
//        errorResponse.setType(TLMessageErrorType.PERMANENT_INFRASTRUCTURE_ERROR);
//        errorResponse.setErrorInfo("PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");
//        errorResponse.setErrorCode(500);
//        errorReturn.setErrorResponse(errorResponse);
//
//        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any(), any()))
//                .thenReturn(Single.just(errorReturn));
//
//        dnpDeciderProcessorRx
//                .processMessage(mpfIntermediateMessage)
//                .test()
//                .assertFailureAndMessage(MessageProcessException.class,
//                        "PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");
//
//        Mockito.verify(deciderMessageHandlerRx, times(1))
//                .processMessage(any(), any(), any());
//    }

    @Test
    public void handlerThrowExceptionFailureTest() {


        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(MessageProcessException.class,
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
}
