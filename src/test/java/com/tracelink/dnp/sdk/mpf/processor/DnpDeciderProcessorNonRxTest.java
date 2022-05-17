/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.processor;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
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
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MessagePayload;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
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

@PrepareForTest({
    JsonSchemaManager.class
})
@RunWith(PowerMockRunner.class)
public class DnpDeciderProcessorNonRxTest extends MPFTestBaseHelper {
    private volatile TLDeciderMessageHandler deciderMessageHandler;
    private volatile DnpDeciderProcessor dnpDeciderProcessor;
    private volatile TLDeciderMessageHandler disableTranslateDeciderMessageHandler;
    private volatile DnpDeciderProcessor disableTranslateDnpDeciderProcessor;
    private MessageInternal messageInternal;
    private MPFIntermidateMessage mpfIntermidateMessage;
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
        System.out.println("**** Begin Test " + DnpDeciderProcessorNonRxTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DnpDeciderProcessorNonRxTest.class);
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
        deciderMessageHandler = mock(Decider.class);
        context = mock(DnpContext.class);
        headers = mock(Headers.class);
        eventHeaders = (EventHeaders) mock(EventHeadersImpl.class);
        Mockito.when(context.headers()).thenReturn(headers);
        Mockito.when(context.headers().event()).thenReturn(eventHeaders);
        ContextLogger logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        messageInternal = MPFBaseUtil.createMockDeciderMessageInternal(logger);
        MPFContext mpfContext = mock(MPFContext.class);
        Mockito.when(mpfContext.inputMessageType()).thenReturn("debug:unit-test:v1");
        mpfIntermidateMessage = new MPFIntermidateMessage(messageInternal, mpfContext, contextReqs);

        Vertx vertx = mock(Vertx.class);
        JsonObject moduleConfig = mock(JsonObject.class);
        DnpMessageProcessorBuilder messageProcessorBuilder = new DnpMessageProcessorBuilder()
                .withVertx(vertx)
                .withModuleConfig(moduleConfig)
                .withModuleContext(moduleContext)
                .withMessageHandler(deciderMessageHandler)
                .withScanRecord(createScanRecord(deciderMessageHandler))
                .withLicensePlate("lp");
        redisClient = RedisClientHolder.getInstance(vertx);
        dnpDeciderProcessor = new DnpDeciderProcessor(messageProcessorBuilder);
        dnpDeciderProcessor = spy(dnpDeciderProcessor);
        disableTranslateDeciderMessageHandler = mock(DisableTranslateDecider.class);
        DnpMessageProcessorBuilder disableTranslateProcessorBuilder = new DnpMessageProcessorBuilder()
                .withVertx(vertx)
                .withModuleConfig(moduleConfig)
                .withModuleContext(moduleContext)
                .withMessageHandler(disableTranslateDeciderMessageHandler)
                .withScanRecord(createScanRecord(disableTranslateDeciderMessageHandler))
                .withLicensePlate("lp");
        disableTranslateDnpDeciderProcessor = new DnpDeciderProcessor(disableTranslateProcessorBuilder);
        disableTranslateDnpDeciderProcessor = spy(disableTranslateDnpDeciderProcessor);
        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any())).thenReturn(Completable.complete());

        initTLBuilderMock(context, mpfIntermidateMessage);
        initTranslationMocks(messageInternal, context, logger);
    }

    @After
    public void clean() {

    }

    @Test
    public void deciderTranslatePositiveTestV2() throws InterruptedException {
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

        Mockito.when(deciderMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);
        dnpDeciderProcessor
                .processMessage(mpfIntermidateMessage).test()
                .await()
                .assertValue(value -> StringUtils.contains(value.get(0).getPayload(),"hello apt"));
    }

    @Test
    public void disableTranslateFlagTestV2() throws InterruptedException {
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

        Mockito.when(disableTranslateDeciderMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);
        disableTranslateDnpDeciderProcessor
                .processMessage(mpfIntermidateMessage).test()
                .await()
                .assertValue(value -> StringUtils.contains(value.get(0).getPayload(), k1));
    }

    @Test
    public void deciderPositiveTest() {

        TLDeciderMessageReturnSuccess returnSuccess = new TLDeciderMessageReturnSuccess();
        TLActivityRequestMessage requestMessage = new TLActivityRequestMessage();
        requestMessage.setMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE);
        requestMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        requestMessage.setPayload(new MessagePayload());
        returnSuccess.setDeciderMessage(requestMessage);

        Mockito.when(deciderMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);

        dnpDeciderProcessor
                .processMessage(mpfIntermidateMessage)
                .test()
                .assertNoErrors();
    }

    @Test
    public void deciderTranslatePositiveTest() throws InterruptedException {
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

        Mockito.when(deciderMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);
        dnpDeciderProcessor
                .processMessage(mpfIntermidateMessage).test()
                .await()
                .assertValue(value -> StringUtils.contains(value.get(0).getPayload(),"hello apt"));
    }

    @Test
    public void disableTranslateFlagTest() throws InterruptedException {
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

        Mockito.when(disableTranslateDeciderMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);
        disableTranslateDnpDeciderProcessor
                .processMessage(mpfIntermidateMessage).test()
                .await()
                .assertValue(value -> StringUtils.contains(value.get(0).getPayload(), k1));
    }

    @Test
    public void noDecisionMessageFailureTest() {
        TLDeciderMessageReturnSuccess returnSuccess = new TLDeciderMessageReturnSuccess();
        Mockito.when(deciderMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(returnSuccess);
        try {
            dnpDeciderProcessor
                    .processMessage(mpfIntermidateMessage)
                    .blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(deciderMessageHandler, times(1))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MPFBadRequestException);
            Assert.assertEquals(e.getCause().getMessage(), "deciderMessage is empty");
        }
    }


    @Test
    public void transientExceptionFailureTest() throws Exception{
        TLDeciderMessageReturnError errorReturn = new TLDeciderMessageReturnError();
        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
        errorResponse.setType(TLMessageErrorType.TRANSIENT_ERROR);
        errorResponse.setErrorInfo("TRANSIENT_ERROR_MESSAGE");
        errorResponse.setErrorCode(503);
        errorReturn.setErrorResponse(errorResponse);

        try {
            Mockito.when(deciderMessageHandler.processMessage(any(), any(), any()))
                    .thenReturn(errorReturn);

            dnpDeciderProcessor.processMessage(mpfIntermidateMessage).blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(deciderMessageHandler, times(5))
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

        Mockito.when(deciderMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(errorReturn);

        try {
            dnpDeciderProcessor
                    .processMessage(mpfIntermidateMessage)
                    .blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(deciderMessageHandler, times(1))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
            Assert.assertEquals(e.getCause().getMessage(), "PERMANENT_ERROR_MESSAGE");
        }
    }

    @Test
    public void permanentInfrastructureExceptionFailureTest() {
        TLDeciderMessageReturnError errorReturn = new TLDeciderMessageReturnError();
        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
        errorResponse.setType(TLMessageErrorType.PERMANENT_INFRASTRUCTURE_ERROR);
        errorResponse.setErrorInfo("PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");
        errorResponse.setErrorCode(500);
        errorReturn.setErrorResponse(errorResponse);

        Mockito.when(deciderMessageHandler.processMessage(any(), any(), any()))
                .thenReturn(errorReturn);

        try {
            dnpDeciderProcessor
                    .processMessage(mpfIntermidateMessage)
                    .blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(deciderMessageHandler, times(1))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
            Assert.assertEquals(e.getCause().getMessage(), "PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");
        }
    }

    @Test
    public void handlerThrowExceptionFailureTest() {


        Mockito.when(deciderMessageHandler.processMessage(any(), any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        try {
            dnpDeciderProcessor
                    .processMessage(mpfIntermidateMessage)
                    .blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(deciderMessageHandler, times(1))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
            Assert.assertEquals(e.getCause().getMessage(), "Illegal State");
        }
    }

    @TLMessageHandler(
            messageType = "app-name:decider:v1",
            messageService = "app-name:decider-service:v1"
    )
    public static class Decider extends TLDeciderMessageHandler{

        @Override
        public TLDeciderMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext, TLObject payload) {
            return null;
        }
    }
    @TLMessageHandler(
            messageType = "app-name:decider:v1",
            messageService = "app-name:decider-service:v1",
            disableTranslation = true
    )
    public static class DisableTranslateDecider extends TLDeciderMessageHandler{

        @Override
        public TLDeciderMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext, TLObject payload) {
            return null;
        }
    }
}
