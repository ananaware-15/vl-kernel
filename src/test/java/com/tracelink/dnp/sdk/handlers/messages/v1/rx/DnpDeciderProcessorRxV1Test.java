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
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLActivityRequestMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnError;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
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
 * The test class for DnpDeciderProcessorRx
 */
@PrepareForTest({
        JsonSchemaManager.class
})
@RunWith(PowerMockRunner.class)
public class DnpDeciderProcessorRxV1Test extends MPFTestBaseHelper {
    private volatile TLDeciderMessageHandlerRx deciderMessageHandlerRx;
    private volatile DnpDeciderProcessorRxV1 dnpDeciderProcessorRx;
    private volatile TLDeciderMessageHandlerRx disableTranslateDeciderMessageHandlerRx;
    private volatile DnpDeciderProcessorRxV1 disableTranslateDnpDeciderProcessorRx;
    private MessageInternal messageInternal;
    private MPFIntermediateMessageV1 mpfIntermediateMessage;
    private DnpContextRx context = mock(DnpContextRx.class);
    private Headers headers;
    private EventHeaders eventHeaders;
    private MPFContext mpfContext = mock(MPFContext.class);
    private static ClassLoader classLoader;
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DnpDeciderProcessorRxV1Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DnpDeciderProcessorRxV1Test.class);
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
        headers = mock(Headers.class);
        eventHeaders = (EventHeaders) mock(EventHeadersImpl.class);
        Mockito.when(context.headers()).thenReturn(headers);
        Mockito.when(context.headers().event()).thenReturn(eventHeaders);
        ContextLogger logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        messageInternal = MPFBaseUtil.createMockDeciderMessageInternal(logger);
        MPFContext mpfContext = mock(MPFContext.class);
        Mockito.when(mpfContext.inputMessageType()).thenReturn("debug:unit-test:v1");
        mpfIntermediateMessage = new MPFIntermediateMessageV1(messageInternal, mpfContext, contextReqs);

        Vertx vertx = mock(Vertx.class);
        JsonObject moduleConfig = mock(JsonObject.class);
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(deciderMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(deciderMessageHandlerRx));
        dnpDeciderProcessorRx = new DnpDeciderProcessorRxV1(messageProcessorBuilder);
        dnpDeciderProcessorRx = spy(dnpDeciderProcessorRx);
        disableTranslateDeciderMessageHandlerRx = mock(DisableTranslateDecider.class);
        DnpMessageProcessorV1Builder disableTranslateProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(disableTranslateDeciderMessageHandlerRx)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate("lp")
                        .withScanRecord(createScanRecord(disableTranslateDeciderMessageHandlerRx));
        disableTranslateDnpDeciderProcessorRx = new DnpDeciderProcessorRxV1(disableTranslateProcessorBuilder);
        disableTranslateDnpDeciderProcessorRx = spy(disableTranslateDnpDeciderProcessorRx);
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
    public void deciderPositiveTest() {
        TLDeciderMessageReturnSuccess returnSuccess = new TLDeciderMessageReturnSuccess();
        TLActivityRequestMessage requestMessage = new TLActivityRequestMessage();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setDeciderMessage(requestMessage);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors();
    }

    @Test
    public void deciderTranslatePositiveTestV2() {
        ContextLogger logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        initTranslationMocksV2(messageInternal, context, logger);
        TLDeciderMessageReturnSuccess returnSuccess = new TLDeciderMessageReturnSuccess();
        TLActivityRequestMessage requestMessage = new TLActivityRequestMessage();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        requestMessage.setPayload(messagePayload);
        returnSuccess.setDeciderMessage(requestMessage);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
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
        TLDeciderMessageReturnSuccess returnSuccess = new TLDeciderMessageReturnSuccess();
        TLActivityRequestMessage requestMessage = new TLActivityRequestMessage();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        requestMessage.setPayload(messagePayload);
        returnSuccess.setDeciderMessage(requestMessage);

        Mockito.when(disableTranslateDeciderMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        disableTranslateDnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((MessageInternal) value.get(0)).getPayload(), k1));
    }

    @Test
    public void deciderTranslatePositiveTest() {
        TLDeciderMessageReturnSuccess returnSuccess = new TLDeciderMessageReturnSuccess();
        TLActivityRequestMessage requestMessage = new TLActivityRequestMessage();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        requestMessage.setPayload(messagePayload);
        returnSuccess.setDeciderMessage(requestMessage);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((MessageInternal) value.get(0)).getPayload(), "hello apt"));
    }

    @Test
    public void disableTranslateFlagTest() {
        TLDeciderMessageReturnSuccess returnSuccess = new TLDeciderMessageReturnSuccess();
        TLActivityRequestMessage requestMessage = new TLActivityRequestMessage();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        requestMessage.setPayload(messagePayload);
        returnSuccess.setDeciderMessage(requestMessage);

        Mockito.when(disableTranslateDeciderMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        disableTranslateDnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertNoErrors()
                .assertValue(value -> StringUtils.contains(((MessageInternal) value.get(0)).getPayload(), k1));
    }

    @Test
    public void noDecisionMessageFailureTest() {
        TLDeciderMessageReturnSuccess returnSuccess = new TLDeciderMessageReturnSuccess();
        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailure(MPFBadRequestException.class);
    }


    @Test
    public void transientExceptionFailureTest() throws Exception {
        TLDeciderMessageReturnError errorReturn = new TLDeciderMessageReturnError();
        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
        errorResponse.setType(TLMessageErrorType.TRANSIENT_ERROR);
        errorResponse.setErrorInfo("TRANSIENT_ERROR_MESSAGE");
        errorResponse.setErrorCode(503);
        errorReturn.setErrorResponse(errorResponse);

        try {
            Mockito.when(deciderMessageHandlerRx.processMessage(any(), any(), any()))
                    .thenReturn(Single.just(errorReturn));

            dnpDeciderProcessorRx.processMessage(mpfIntermediateMessage).blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(deciderMessageHandlerRx, times(EnvironmentUtils.getMessageRetries()))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
        }
    }

    @Test
    public void permanentExceptionFailureTest() {
        TLDeciderMessageReturnError errorReturn = new TLDeciderMessageReturnError();
        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
        errorResponse.setType(TLMessageErrorType.PERMANENT_ERROR);
        errorResponse.setErrorInfo("PERMANENT_ERROR_MESSAGE");
        errorResponse.setErrorCode(400);
        errorReturn.setErrorResponse(errorResponse);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(errorReturn));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(MessageProcessException.class,
                        "PERMANENT_ERROR_MESSAGE");

        Mockito.verify(deciderMessageHandlerRx, times(1))
                .processMessage(any(), any(), any());
    }

    @Test
    public void permanentInfrastructureExceptionFailureTest() {
        TLDeciderMessageReturnError errorReturn = new TLDeciderMessageReturnError();
        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
        errorResponse.setType(TLMessageErrorType.PERMANENT_INFRASTRUCTURE_ERROR);
        errorResponse.setErrorInfo("PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");
        errorResponse.setErrorCode(500);
        errorReturn.setErrorResponse(errorResponse);

        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(errorReturn));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(MessageProcessException.class,
                        "PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");

        Mockito.verify(deciderMessageHandlerRx, times(1))
                .processMessage(any(), any(), any());
    }

    @Test
    public void handlerThrowExceptionFailureTest() {


        Mockito.when(deciderMessageHandlerRx.processMessage(any(), any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        dnpDeciderProcessorRx
                .processMessage(mpfIntermediateMessage)
                .test()
                .assertFailureAndMessage(MessageProcessException.class,
                        "Illegal State");

        Mockito.verify(deciderMessageHandlerRx, times(1))
                .processMessage(any(), any(), any());
    }

    @TLMessageHandler(
            messageType = "app-name:decider:v1",
            messageService = "app-name:decider-service:v1"
    )
    public static class Decider extends TLDeciderMessageHandlerRx {

        @Override
        public Single<TLDeciderMessageReturn> processMessage(DnpContextRx dnpContextRx,
                                                             MPFContext mpfContext, TLObject payload) {
            return null;
        }
    }

    @TLMessageHandler(
            messageType = "app-name:decider:v1",
            messageService = "app-name:decider-service:v1",
            disableTranslation = true
    )
    public static class DisableTranslateDecider extends TLDeciderMessageHandlerRx {

        @Override
        public Single<TLDeciderMessageReturn> processMessage(DnpContextRx dnpContextRx,
                                                             MPFContext mpfContext, TLObject payload) {
            return null;
        }
    }
}
