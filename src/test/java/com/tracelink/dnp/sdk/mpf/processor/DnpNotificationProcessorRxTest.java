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
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MessageProcessException;
import com.tracelink.dnp.api.handlers.messages.rx.TLNotificationMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.api.messages.TLMessageErrorResponse;
import com.tracelink.dnp.api.messages.TLMessageErrorType;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnError;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLStartProcessingMessage;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.Data;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.LocalizedValueTypeDefinition;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.translate.TranslateClientImpl;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpNotificationProcessorRx;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MessagePayload;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.redisclient.api.TLRedisClient;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.Json;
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
import java.util.Map;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createLoggerForHandler;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;

@PrepareForTest({
    JsonSchemaManager.class
})
@RunWith(PowerMockRunner.class)
public class DnpNotificationProcessorRxTest extends MPFTestBaseHelper {
    private volatile TLNotificationMessageHandlerRx notificationMessageHandlerRx;
    private volatile DnpNotificationProcessorRx dnpNotificationProcessorRx;
    private MessageInternal messageInternal;
    private MPFIntermidateMessage mpfIntermidateMessage;
    private static final String detailedKey1 = "incident.welcomeMessage";
    private static final String detailedKey2 = "incident.farewellMessage";
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";
    private DnpContextRx context = mock(DnpContextRx.class);
    private MPFContext mpfContext = mock(MPFContext.class);
    private static ClassLoader classLoader;
    private static ModuleContext moduleContext;
    private RedisClient redisClient;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DnpNotificationProcessorRxTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DnpNotificationProcessorRxTest.class);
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
        messageInternal = MPFBaseUtil.createMockActivityRequestMessageInternal();
        context = mock(DnpContextRx.class);
        ContextLogger logger = mock(ContextLogger.class);
        Mockito.when(context.log()).thenReturn(logger);
        mpfContext = mock(MPFContext.class);
        mpfIntermidateMessage = new MPFIntermidateMessage(messageInternal, Maybe.just(context),
                mpfContext);
        Vertx vertx = mock(Vertx.class);
        JsonObject moduleConfig = mock(JsonObject.class);
        DnpMessageProcessorBuilder messageProcessorBuilder = new DnpMessageProcessorBuilder()
                .withVertx(vertx)
                .withModuleConfig(moduleConfig)
                .withModuleContext(moduleContext)
                .withMessageHandler(notificationMessageHandlerRx)
                .withLicensePlate("lp");
        dnpNotificationProcessorRx = new DnpNotificationProcessorRx(messageProcessorBuilder);
        dnpNotificationProcessorRx = spy(dnpNotificationProcessorRx);
        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any())).thenReturn(Completable.complete());
        initTranslationMocks();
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

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermidateMessage)
                .test()
                .assertNoErrors();
    }

    @Test
    public void notificationPositiveTest12() {

        TLNotificationMessageReturnSuccess returnSuccess = new TLNotificationMessageReturnSuccess();

        TLStartProcessingMessage startProcessingMessage = new TLStartProcessingMessage();
        startProcessingMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        startProcessingMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE);
        startProcessingMessage.setPayload(new MessagePayload());
        returnSuccess.setStartProcessingMessages(List.of(startProcessingMessage));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermidateMessage)
                .test()
                .assertNoErrors();
    }

    @Test
    public void notificationTranslatePositiveTest() {
        TLNotificationMessageReturnSuccess returnSuccess = new TLNotificationMessageReturnSuccess();

        TLStartProcessingMessage startProcessingMessage = new TLStartProcessingMessage();
        startProcessingMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        startProcessingMessage.setMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE);
        String k1 = String.format(SOLUTION_KEY_FORMAT, "incident.welcomeMessage");
        MessagePayload messagePayload = new MessagePayload();
        messagePayload.setId(k1);
        messagePayload.setName("LIBSDK");
        startProcessingMessage.setPayload(messagePayload);
        returnSuccess.setStartProcessingMessages(List.of(startProcessingMessage));

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermidateMessage)
                .test()
                .assertNoErrors()                
                .assertValue(value -> StringUtils.contains(value.get(0).getPayload(),"hello apt"));
        
    }

    @Test
    public void invalidFactFailureTest() {
        TLNotificationMessageReturnSuccess returnSuccess = new TLNotificationMessageReturnSuccess();
        TLFactMessage tlFactMessage = new TLFactMessage();
        returnSuccess.setFacts(List.of(tlFactMessage));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermidateMessage)
                .test()
                .assertFailure(MPFBadRequestException.class);
    }

    @Test
    public void invalidStartMessageProcessingFailureTest() {
        TLNotificationMessageReturnSuccess returnSuccess = new TLNotificationMessageReturnSuccess();
        TLStartProcessingMessage startProcessingMessage = new TLStartProcessingMessage();
        returnSuccess.setStartProcessingMessages(List.of(startProcessingMessage));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermidateMessage)
                .test()
                .assertFailure(MPFBadRequestException.class);
    }

    @Test
    public void invalidStartMessageProcessingFailureTest2() {
        TLNotificationMessageReturnSuccess returnSuccess = new TLNotificationMessageReturnSuccess();
        TLStartProcessingMessage startProcessingMessage = new TLStartProcessingMessage();
        startProcessingMessage.setMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE);
        startProcessingMessage.setMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE);
        startProcessingMessage.setPayload(new MessagePayload());
        returnSuccess.setStartProcessingMessages(List.of(startProcessingMessage));
        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(returnSuccess));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermidateMessage)
                .test()
                .assertFailure(MPFBadRequestException.class);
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
            Mockito.when(notificationMessageHandlerRx.processMessage(any(), any(), any()))
                    .thenReturn(Single.just(errorReturn));

            dnpNotificationProcessorRx.processMessage(mpfIntermidateMessage).blockingGet();
            Assert.fail("No exception thrown from a negative test");
        } catch (Exception e) {
            Mockito.verify(notificationMessageHandlerRx, times(5))
                    .processMessage(any(), any(), any());
            Assert.assertTrue(e.getCause() instanceof MessageProcessException);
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

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(errorReturn));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermidateMessage)
                .test()
                .assertFailureAndMessage(MessageProcessException.class,
                        "PERMANENT_ERROR_MESSAGE");

        Mockito.verify(notificationMessageHandlerRx, times(1))
                .processMessage(any(), any(), any());
    }

    @Test
    public void permanentInfrastructureExceptionFailureTest() {
        TLNotificationMessageReturnError errorReturn = new TLNotificationMessageReturnError();
        TLMessageErrorResponse errorResponse = new TLMessageErrorResponse();
        errorResponse.setType(TLMessageErrorType.PERMANENT_INFRASTRUCTURE_ERROR);
        errorResponse.setErrorInfo("PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");
        errorResponse.setErrorCode(500);
        errorReturn.setErrorResponse(errorResponse);

        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any(), any()))
                .thenReturn(Single.just(errorReturn));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermidateMessage)
                .test()
                .assertFailureAndMessage(MessageProcessException.class,
                        "PERMANENT_INFRASTRUCTURE_ERROR_MESSAGE");

        Mockito.verify(notificationMessageHandlerRx, times(1))
                .processMessage(any(), any(), any());
    }

    @Test
    public void handlerThrowExceptionFailureTest() {


        Mockito.when(notificationMessageHandlerRx.processMessage(any(), any(), any()))
                .thenThrow(new IllegalStateException("Illegal State"));

        dnpNotificationProcessorRx
                .processMessage(mpfIntermidateMessage)
                .test()
                .assertFailureAndMessage(MessageProcessException.class,
                        "Illegal State");

        Mockito.verify(notificationMessageHandlerRx, times(1))
                .processMessage(any(), any(), any());
    }

    @TLMessageHandler(
            messageType = "app-name:notification:v1",
            messageService = "app-name:notification-service:v1"
    )
    public static class Notification extends TLNotificationMessageHandlerRx<TLObject>{

        @Override
        public Single<TLNotificationMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext, TLObject payload) {
            return null;
        }
    }


    private void initTranslationMocks() {
        redisClient = PowerMockito.mock(RedisClient.class);
        TLRedisClient tlRedisClient = PowerMockito.mock(TLRedisClient.class);
        Mockito.doReturn(Single.just(tlRedisClient))
                .when(redisClient).init();

        HeadersInternalRequestHeaderV2 headers = MessageUtils.getHeadersFromMessage(messageInternal,
                moduleContext,"app-name:activity-service:v1app-name:activity:v1");

        headers.setLocalizationCode("en-US");
        ContextLogger logger = createLoggerForHandler(headers,
                "TLActivityMessageHandlerRx",
                moduleContext);

        Mockito.when(context.log()).thenReturn(logger);
        var events = PowerMockito.mock(EventClientRx.class);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("hello apt")
                .withLanguage("en-US")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Hallo apt")
                .withLanguage("de")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("bye apt")
                .withLanguage("en-US")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv4 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Tschüss apt")
                .withLanguage("de")
                .withIsRef(false);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1,
                localizedValueTypeDefinitionv2);


        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv3,
                localizedValueTypeDefinitionv4);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Data data2 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv2);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, Json.encode(data1),
                        detailedKey2, Json.encode(data2)));

        Mockito.doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());

        TranslateClient translateClient = new TranslateClientImpl(redisClient,
                headers,
                "xyz"
                ,logger
                ,events);
        Mockito.when(context.translate()).thenReturn(translateClient);
    }
}
