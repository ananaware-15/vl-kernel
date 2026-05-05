/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.github.jknack.handlebars.internal.text.StringEscapeUtils;
import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageContext;
import com.tracelink.dnp.adminutils.mpf.message.MessageRequestDetail;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv4.MessageServiceManagerTimerMessagePayloadV4;
import com.tracelink.dnp.pojos.messageservicemanager.timermessagepayloadv5.MessageServiceManagerTimerMessagePayloadV5;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.Data;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.LocalizedValueTypeDefinition;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.util.Guid;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.json.Json;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.core.tracing.TracingPolicy;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.mockito.internal.verification.VerificationModeFactory;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_AWS_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_TL_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE_PRESIGNED_URL;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OTHER_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_GROUP_NAME2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION_KEY2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PAYLOAD_SCHEMA_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PRESIGNED_URL_PAYLOAD_SCHEMA_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.VERSION_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockHeadersInternalRequestHeaderV2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockKafkaConsumerRecords;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getPayload;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.getMPFDeciderErrorMessageTypeFQN;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.API_TOKEN_KEY_CENSOR;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.API_TOKEN_SECRET_CENSOR;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.AUTHZ_TOKEN_CENSOR;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.ERROR_MESSAGE_PAYLOAD_SCHEMA;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.LICENSE_PLATE_DELIMITER;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MAX_NUMBER_OF_LICENSE_PLATE_SEGMENTS;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MAX_NUM_OF_LP_SEGMENTS_DEFAULT;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.PAYLOAD_CENSOR;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.getParentProcessingId;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

/**
 * Test class for message utils.
 * Created on 6/3/20
 *
 * @author Alex Stucki
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Utils.class})
public class MessageUtilsTest extends MPFTestBaseHelper {

    private ModuleContext moduleContext;
    private ContextLogger contextLogger;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private static DnpContextRx context;

    @BeforeClass
    public static void beforeClass() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MessageUtilsTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MessageUtilsTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void before() throws Exception {
        init();
        contextLogger = UnitTestUtils.createUnitTestLogger(getClass());
        PowerMockito.mockStatic(Utils.class);
        when(Utils.createStartUpLogger(anyString(), anyString(), any(ModuleContext.class)))
                .thenReturn(contextLogger);
        when(Utils.createLogger(any(HeadersInternalRequestHeaderV2.class), anyString(), any(ModuleContext.class)))
                .thenReturn(contextLogger);

        moduleContext = mock(ModuleContext.class);
        when(moduleContext.getModuleClassLoader()).thenReturn(getClass().getClassLoader());
        mpfIntermediateMessage = new MPFIntermediateMessageV2(MPFBaseUtil.createMockNotificationMessage(contextLogger))
                .withUpdatedHeader(new HeadersInternalRequestHeaderV2().withContext(new HeaderContextV2()));
    }

    @Test
    public void testCreateLoggerForHandlers() {
        var headers = new HeadersInternalRequestHeaderV2();
        headers.setEventName("event");
        headers.setDataspace("default");
        headers.setLicensePlate("lp");
        var context = new HeaderContextV2();
        context.setOwnerId("owner");
        headers.setContext(context);
        String handlerClassName = "handlerclass";
        assertNotNull(MessageUtils.createLoggerForHandler(headers, handlerClassName, moduleContext));

        PowerMockito.verifyStatic(Utils.class, VerificationModeFactory.times(1));
        Utils.createLogger(headers, handlerClassName, moduleContext);
    }

    @Test
    public void testTimerPublishFact() {
        var verticleMessenger = new VerticleMessenger(VERTX, moduleContext, contextLogger);
        var metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext,
                verticleMessenger,
                metricRegistry);
        HeaderContextV2 contextV2 = new HeaderContextV2()
                .withOwnerId("OwnerPerson")
                .withAppName("TestApp")
                .withAuthzToken("AuthToken");
        HeadersInternalRequestHeaderV2 headersV2 = new HeadersInternalRequestHeaderV2()
                .withContext(contextV2)
                .withLicensePlate("ILOVNY")
                .withLocalizationCode("locale")
                .withDataspace("Spaaaace")
                .withProcessNetworkId("412")
                .withContextualOwner("416")
                .withSpanId("Spinspan")
                .withTraceId("Tracetrack")
                .withStack(new HashMap<>());

        TransportClientRx clients = Mockito.mock(TransportClientRx.class);
        EventClientRx eventClient = Mockito.mock(EventClientRx.class);
        context = Mockito.mock(DnpContextRx.class);
        doReturn(clients).when(context).transport();
        doReturn(eventClient).when(clients).events();

        Vertx vertx = Mockito.mock(Vertx.class);
        VertxTracer<TraceMessageOperationInformation, TLOperation> mockedTracer = Mockito.mock(VertxTracer.class);
        VertxInternal vertxInternal = Mockito.mock(VertxInternal.class);
        Mockito.when(vertxInternal.tracer()).thenReturn(mockedTracer);
        Mockito.when(vertx.getDelegate()).thenReturn(vertxInternal);
        MessageClientRxImpl spiedMessageClientRx;
        MessageClientRxImpl messageClientRx = new MessageClientRxImpl(contextLogger,
                createMockHeadersInternalRequestHeaderV2(),
                moduleContext,
                vertx,
                eventClient, contextReqs);
        spiedMessageClientRx = spy(messageClientRx);
        ForwardingOutboundMpfMessageV1 message = new ForwardingOutboundMpfMessageV1();

        TimerFactHolder factHolder = new TimerFactHolder.Builder<>()
                .setMessageClient(spiedMessageClientRx)
                .setMessageType("type")
                .setPayload(message)
                .setAuthzToken("AuthTokenOVERWRITE")
                .setLicensePlate("licensePlateOVERWRITE")
                .setLocalizationCode("localeOVERWRITE")
                .setProcessNetworkId("pnId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack("")
                .setHeaderStack("null")
                .setDestinationRegion(CURRENT_TL_REGION)
                .build();

        HeadersInternalRequestHeaderV2 headers =
                MessageUtils.createTimerMessageInternalRequestHeader(headersV2,factHolder);

        assertEquals("AuthTokenOVERWRITE", headers.getContext().getAuthzToken());
        assertEquals("licensePlateOVERWRITE", headers.getLicensePlate());
        assertEquals("localeOVERWRITE", headers.getLocalizationCode());
        assertEquals("TestApp", headers.getContext().getAppName());
    }

    @Test
    public void testTimerPublishFactInvalidHeaderStack() {
        var verticleMessenger = new VerticleMessenger(VERTX, moduleContext, contextLogger);
        var metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext,
                verticleMessenger,
                metricRegistry);
        HeaderContextV2 contextV2 = new HeaderContextV2()
                .withOwnerId("OwnerPerson")
                .withAppName("TestApp")
                .withAuthzToken("AuthToken");
        HeadersInternalRequestHeaderV2 headersV2 = new HeadersInternalRequestHeaderV2()
                .withContext(contextV2)
                .withLicensePlate("ILOVNY")
                .withLocalizationCode("locale")
                .withDataspace("Spaaaace")
                .withProcessNetworkId("412")
                .withContextualOwner("416")
                .withSpanId("Spinspan")
                .withTraceId("Tracetrack")
                .withStack(new HashMap<>());

        TransportClientRx clients = Mockito.mock(TransportClientRx.class);
        EventClientRx eventClient = Mockito.mock(EventClientRx.class);
        context = Mockito.mock(DnpContextRx.class);
        doReturn(clients).when(context).transport();
        doReturn(eventClient).when(clients).events();

        Vertx vertx = Mockito.mock(Vertx.class);
        VertxTracer<TraceMessageOperationInformation, TLOperation> mockedTracer = Mockito.mock(VertxTracer.class);
        VertxInternal vertxInternal = Mockito.mock(VertxInternal.class);
        Mockito.when(vertxInternal.tracer()).thenReturn(mockedTracer);
        Mockito.when(vertx.getDelegate()).thenReturn(vertxInternal);
        MessageClientRxImpl spiedMessageClientRx;
        MessageClientRxImpl messageClientRx = new MessageClientRxImpl(contextLogger,
                createMockHeadersInternalRequestHeaderV2(),
                moduleContext,
                vertx,
                eventClient, contextReqs);
        spiedMessageClientRx = spy(messageClientRx);
        ForwardingOutboundMpfMessageV1 message = new ForwardingOutboundMpfMessageV1();

        TimerFactHolder factHolder = new TimerFactHolder.Builder<>()
                .setMessageClient(spiedMessageClientRx)
                .setMessageType("type")
                .setPayload(message)
                .setAuthzToken("AuthTokenOVERWRITE")
                .setLicensePlate("licensePlateOVERWRITE")
                .setLocalizationCode("localeOVERWRITE")
                .setProcessNetworkId("pnId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setStack("")
                .setHeaderStack(null)
                .setDestinationRegion(CURRENT_TL_REGION)
                .build();

        HeadersInternalRequestHeaderV2 headers =
                MessageUtils.createTimerMessageInternalRequestHeader(headersV2,factHolder);

        assertEquals("AuthTokenOVERWRITE", headers.getContext().getAuthzToken());
        assertEquals("licensePlateOVERWRITE", headers.getLicensePlate());
        assertEquals("localeOVERWRITE", headers.getLocalizationCode());
        assertEquals("TestApp", headers.getContext().getAppName());
    }

    @Test
    public void testCreateTimerHeaders() {
        HeaderContextV2 contextV2 = new HeaderContextV2()
                .withOwnerId("OwnerPerson")
                .withAppName("TestApp")
                .withAuthzToken("AuthToken");
        HeadersInternalRequestHeaderV2 headersV2 = new HeadersInternalRequestHeaderV2()
                .withContext(contextV2)
                .withLicensePlate("ILOVNY")
                .withLocalizationCode("locale")
                .withDataspace("Spaaaace")
                .withProcessNetworkId("412")
                .withContextualOwner("416")
                .withSpanId("Spinspan")
                .withTraceId("Tracetrack")
                .withServiceId("serviceIdOrig")
                .withStack(new HashMap<>());

        MessageClientRxImpl messageClientRx = mock(MessageClientRxImpl.class);
        ForwardingOutboundMpfMessageV1 message = new ForwardingOutboundMpfMessageV1();

        TimerFactHolder factHolder = new TimerFactHolder.Builder<>()
                .setMessageClient(messageClientRx)
                .setMessageType("type")
                .setPayload(message)
                .setAuthzToken("AuthTokenOVERWRITE")
                .setLicensePlate("licensePlateOVERWRITE")
                .setLocalizationCode("localeOVERWRITE")
                .setProcessNetworkId("pnId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setServiceId("serviceIdNew")
                .setStack("")
                .setHeaderStack("{\"0\":\"olympus|eventgateway|module-eventgateway|mpf-test:create-helloWorld-rx:v1\","
                        + "\"1\": \"local|mpf-test|module-mpf-test|mpf-test:create-helloWorld-rx:v1\","
                        + "\"2\": \"local|mpf-test-js|module-mpf-test-js|mpf-test-js:simple-js-notification-messageType:v1|null\"}")
                .setDestinationRegion(CURRENT_TL_REGION)
                .build();

        HeadersInternalRequestHeaderV2 headers =
                MessageUtils.createTimerMessageInternalRequestHeader(headersV2,factHolder);

        assertEquals("AuthTokenOVERWRITE", headers.getContext().getAuthzToken());
        assertEquals("licensePlateOVERWRITE", headers.getLicensePlate());
        assertEquals("localeOVERWRITE", headers.getLocalizationCode());
        assertEquals("mpf-test-js", headers.getContext().getAppName());
        assertEquals("serviceIdNew", headers.getServiceId());

        TimerRequestHolder requestHolder = new TimerRequestHolder.Builder()
                .setMessageClient(messageClientRx)
                .setMessageType("type")
                .setMessageService("service")
                .setPayload(message)
                .setAuthzToken("AuthTokenOVERWRITE")
                .setLicensePlate("licensePlateOVERWRITE")
                .setLocalizationCode("localeOVERWRITE")
                .setProcessNetworkId("pnId")
                .setContextualOwner("contextualOwner")
                .setOwnerId("ownerId")
                .setServiceId("serviceIdNew")
                .setStack("")
                .setHeaderStack("{\"0\":\"olympus|eventgateway|module-eventgateway|mpf-test:create-helloWorld-rx:v1\","
                        + "\"1\": \"local|mpf-test-js|module-mpf-test|mpf-test:create-helloWorld-rx:v1\","
                        + "\"2\": \"local|mpf-test|module-mpf-test-js|mpf-test-js:simple-js-notification-messageType:v1|null\"}")
                .setDestinationRegion(CURRENT_TL_REGION)
                .build();

        headers = MessageUtils.createTimerMessageInternalRequestHeader(headersV2,requestHolder);

        assertEquals("AuthTokenOVERWRITE", headers.getContext().getAuthzToken());
        assertEquals("licensePlateOVERWRITE", headers.getLicensePlate());
        assertEquals("localeOVERWRITE", headers.getLocalizationCode());
        assertEquals("mpf-test", headers.getContext().getAppName());
        assertEquals("serviceIdNew", headers.getServiceId());
    }

    @Test
    public void testGetPayloadActV2() {
        context = Mockito.mock(DnpContextRx.class);
        initTranslationMocksV2(mpfIntermediateMessage, context, contextLogger);
        String v1 = "No UiScreen(s) found matching Route: {{route}}.";
        String v2 = "An error occurred getting UiScreen(s) matching Route: \"/somewhere\".";
        initResourceKeysV2(v1, v2);

        String k1 = "i18n.solution.incident.welcomeMessage.i18n";
        String k2 = "i18n.solution.incident.farewellMessage.i18n";
        HelloRequest helloRequest = new HelloRequest();
        helloRequest.setMessage(StringUtils.joinWith(" ", k1, k2));
        String result = getPayload(contextLogger, helloRequest,"" , context.translate());
        String message = Json.decodeValue(result, HelloRequest.class).getMessage();
        assertThat(message, is(StringUtils.joinWith(" ", v1, v2)));
    }

    @Test
    public void testTranslatePayloadActV2() {
        context = Mockito.mock(DnpContextRx.class);
        initTranslationMocksV2(mpfIntermediateMessage, context, contextLogger);
        String v1 = "No UiScreen(s) found matching Route: {{route}}.";
        String v2 = "An error occurred getting UiScreen(s) matching Route: \"/somewhere\".";
        initResourceKeysV2(v1, v2);
        String payload = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"i18n.solution.incident.welcomeMessage.i18n\",\n" +
                "\t\t\t\"i18n.solution.incident.farewellMessage.i18n\"\n" +
                "\t\t]\n" +
                "\t}";
        String result = MessageUtils.translatePayloadAct(payload, context.translate());
        String expectedResponse = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"" + StringEscapeUtils.escapeJson(v1) + "\",\n" +
                "\t\t\t\"" + StringEscapeUtils.escapeJson(v2) + "\"\n" +
                "\t\t]\n" +
                "\t}";
        assertThat(result, is(expectedResponse));
    }

    private void initResourceKeysV2(String v1, String v2) {
        String detailedKey1 = "incident.welcomeMessage";
        String detailedKey2 = "incident.farewellMessage";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2
                .LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue(v1)
                .withLanguage("en-US");

        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2
                .LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue(v2)
                .withLanguage("en-US");

        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv2);

        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage("en-US").withLocalizedValues(localizedValueTypeDefinitionsv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data2 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage("en-US").withLocalizedValues(localizedValueTypeDefinitionsv2);

        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, Json.encode(data1),
                        detailedKey2, Json.encode(data2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
    }

    @Test
    public void testGetPayloadAct() {
        context = Mockito.mock(DnpContextRx.class);
        initTranslationMocks(mpfIntermediateMessage.getMessage(), context, contextLogger);
        String v1 = "No UiScreen(s) found matching Route: {{route}}.";
        String v2 = "An error occurred getting UiScreen(s) matching Route: \"/somewhere\".";
        initResourceKeys(v1, v2);

        String k1 = "i18n.solution.incident.welcomeMessage.i18n";
        String k2 = "i18n.solution.incident.farewellMessage.i18n";
        HelloRequest helloRequest = new HelloRequest();
        helloRequest.setMessage(StringUtils.joinWith(" ", k1, k2));
        String result = getPayload(contextLogger, helloRequest,"" , context.translate());
        String message = Json.decodeValue(result, HelloRequest.class).getMessage();
        assertThat(message, is(StringUtils.joinWith(" ", v1, v2)));
    }

    @Test
    public void testTranslatePayloadAct() {
        context = Mockito.mock(DnpContextRx.class);
        initTranslationMocks(mpfIntermediateMessage.getMessage(), context, contextLogger);
        String v1 = "No UiScreen(s) found matching Route: {{route}}.";
        String v2 = "An error occurred getting UiScreen(s) matching Route: \"/somewhere\".";
        initResourceKeys(v1, v2);
        String payload = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"i18n.solution.incident.welcomeMessage.i18n\",\n" +
                "\t\t\t\"i18n.solution.incident.farewellMessage.i18n\"\n" +
                "\t\t]\n" +
                "\t}";
        String result = MessageUtils.translatePayloadAct(payload, context.translate());
        String expectedResponse = "\"payload\": {\n" +
                "\t\t\"translatedResult\": [\n" +
                "\t\t\t\"" + StringEscapeUtils.escapeJson(v1) + "\",\n" +
                "\t\t\t\"" + StringEscapeUtils.escapeJson(v2) + "\"\n" +
                "\t\t]\n" +
                "\t}";
        assertThat(result, is(expectedResponse));
    }

    private void initResourceKeys(String v1, String v2) {
        String detailedKey1 = "incident.welcomeMessage";
        String detailedKey2 = "incident.farewellMessage";
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue(v1)
                .withLanguage("en-US")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue(v2)
                .withLanguage("en-US")
                .withIsRef(false);

        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv2);

        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Data data2 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv2);

        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, Json.encode(data1),
                        detailedKey2, Json.encode(data2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
    }

    @Test
    public void testS3Censor(){
        String censoredToken = MessageUtils.censorSensitiveData("\"contextualOwner\":\"27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11\",\"payload\":\"{\\\"schemaVersion\\\":1,\\\"data\\\":{\\\"mpfTestPayloadUrls\\\":{},\\\"mpfTestPayloadInnerUrls\\\":{\\\"testMpfTestPayloadUrlTypeDef\\\":{}},\\\"mpfTestPayloadUrlsList\\\":[]}}\",\"authzToken\":\"eyJhbGciOiJFUzI1NiJ9.eyJVc2VyIjp7ImlkIjoiMGEzMzgzZDAtZjliMC0xMWVhLThlNTYtMDI0MmFjMTEwMDE1IiwiZW1haWwiOiJrY2hpdGFsZSthZG1pbkB0cmFjZWxpbmsuY29tIiwiZ2l2ZW5OYW1lIjoiS2V0YWtpIiwic3VybmFtZSI6IkNoaXRhbGUiLCJhY3RpdmUiOnRydWV9LCJDb21wYW55TWVtYmVyc2hpcHMiOlt7Im5hbWUiOiJQUk9NRVRIRVVTX0FQUExJQ0FUSU9OIiwibmV0d29ya05vZGVJZCI6ImNmN2NjN2Q5LTg1MzgtNGZkOC1iMjg3LTQyYzAxZWZlMGQ0NiJ9XSwiQXBwbGljYXRpb25NZW1iZXJzaGlwcyI6W10sIlByb2Nlc3NOZXR3b3JrTWVtYmVyc2hpcHMiOltdfQ._7xjL1ziyUL_QU3TmTIgMadtVpYaushBH94osHZSi4nsE0OiXM3OrXBJo8TJzoDQ4KB8W9OGnUVOtJt6c2qB1w\",\"spanId\":null,\"apiTokenKey\":\"g3456f3d-2324-1243-1234-53028370d396\",\"apiTokenSecret\":\"ofhgsjdhfgpqh34jngflkgnslkdfg\",\"requestPayload\":\"{\\\"schemaVersion\\\":1,\\\"data\\\":{\\\"mpfTestPayloadUrls\\\":{},\\\"mpfTestPayloadInnerUrls\\\":{\\\"testMpfTestPayloadUrlTypeDef\\\":{}},\\\"mpfTestPayloadUrlsList\\\":[],\\\"retries\\\":3\"}\"");
        assertEquals(censoredToken, "\"contextualOwner\":\"27c47d4d-23bc-4afe-aad5-ee5fa4bd7f11\",\"payload\":\"[CENSORED]\",\"authzToken\":\"[CENSORED]\",\"spanId\":null,\"apiTokenKey\":\"[CENSORED]\",\"apiTokenSecret\":\"[CENSORED]\",\"requestPayload\":\"[CENSORED]\"");
    }

    @Test
    public void testSensitiveDataCensorRecords() {
        String censoredRecords = MessageUtils.censorSensitiveData(getMockKafkaConsumerRecords(contextLogger, "a".repeat(10),
                "b".repeat(10), "c".repeat(100)));

        assertFalse(censoredRecords.contains("a".repeat(10)));
        assertFalse(censoredRecords.contains("b".repeat(10)));
        assertFalse(censoredRecords.contains("c".repeat(100)));

        assertTrue(censoredRecords.contains(AUTHZ_TOKEN_CENSOR));
        assertTrue(censoredRecords.contains(API_TOKEN_KEY_CENSOR));
        assertTrue(censoredRecords.contains(API_TOKEN_SECRET_CENSOR));
        assertTrue(censoredRecords.contains(PAYLOAD_CENSOR));
    }

    @Test
    public void testGetPayloadToUpdateForOutgoingMessage() {
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, MPFBaseUtil
                .createMockTlObjectWithPresignedUrls("pre-signed url"));
        MessageUtils.getPayloadToUpdateForOutgoingMessage(message)
                .test()
                .assertNoErrors()
                .assertValue(value -> value.getRight().equals(message.getPayloadSchemaName()))
                .assertValue(value -> value.getLeft().get("mypresignedurl").equals("pre-signed url"));
    }

    @Test
    public void testGetPayloadToUpdateForOutgoingTimerMessage() {
        Message message = MPFBaseUtil.createMockTimerMessage(contextLogger, MPFBaseUtil
                .createMockTlObjectWithPresignedUrls("pre-signed url"));
        MessageUtils.getPayloadToUpdateForOutgoingMessage(message)
                .test()
                .assertNoErrors()
                .assertValue(value -> value.getRight().equals(PAYLOAD_SCHEMA_NAME))
                .assertValue(value -> value.getLeft().get("mypresignedurl").equals("pre-signed url"));
    }

    @Test
    public void testGetPayloadToUpdateForOutgoingTimerMessageError() {
        String initiatingPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("pre-signed url"));
        int numNestedErrorPayloads = 1;
        String payload = MPFBaseUtil.createMockNestedErrorPayload(numNestedErrorPayloads, initiatingPayload,
                DECIDER_MESSAGE_TYPE_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockTimerMessageError(contextLogger, payload, mock(TranslateClient.class));
        MessageUtils.getPayloadToUpdateForOutgoingMessage(message)
                .test()
                .assertNoErrors()
                .assertValue(value -> value.getRight().equals(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME))
                .assertValue(value -> value.getLeft().get("mypresignedurl").equals("pre-signed url"));
    }

    @Test
    public void testGetUpdatedPayloadForOutgoingTimerErrorMessage() {
        String initiatingPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("pre-signed url"));
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpf s3 location"));
        int numNestedErrorPayloads = 2;
        String payload = MPFBaseUtil.createMockNestedErrorPayload(numNestedErrorPayloads, initiatingPayload,
                DECIDER_MESSAGE_TYPE_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockTimerMessageError(contextLogger, payload, mock(TranslateClient.class));
        MessageUtils.getUpdatedPayloadForOutgoingMessage(message, updatedPayload)
                .test()
                .assertNoErrors()
                .assertValue(value -> {
                    String timerInnerPayload = Json.decodeValue(value, MessageServiceManagerTimerMessagePayloadV4.class)
                            .getData().getPayload();
                    return MPFBaseUtil.getNestedInitiatingPayload(numNestedErrorPayloads, timerInnerPayload)
                            .equals(updatedPayload);
                });
    }

    @Test
    public void testGetUpdatedPayloadForOutgoingMessage() {
        Message message = MPFBaseUtil.createMockDeciderMessage(contextLogger, MPFBaseUtil
                .createMockTlObjectWithPresignedUrls("pre-signed url"));
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpf s3 location"));
        MessageUtils.getUpdatedPayloadForOutgoingMessage(message, updatedPayload)
                .test()
                .assertNoErrors()
                .assertResult(updatedPayload);
    }

    @Test
    public void testGetUpdatedPayloadForOutgoingTimerMessage() {
        Message message = MPFBaseUtil.createMockTimerMessage(contextLogger, MPFBaseUtil
                .createMockTlObjectWithPresignedUrls("pre-signed url"));
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpf s3 location"));
        MessageUtils.getUpdatedPayloadForOutgoingMessage(message, updatedPayload)
                .test()
                .assertNoErrors()
                .assertValue(val -> Json.decodeValue(val, MessageServiceManagerTimerMessagePayloadV5.class)
                        .getData().getPayload().equals(updatedPayload));
    }

    @Test
    public void testGetPayloadToUpdateForIncomingMessage() {
        String payload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("pre-signed url"));
        MessageUtils.getNestedPayloadToUpdateForMessage(payload, PAYLOAD_SCHEMA_NAME)
                .test()
                .assertNoErrors()
                .assertValue(value -> value.getRight().equals(PAYLOAD_SCHEMA_NAME))
                .assertValue(value -> value.getLeft().get("mypresignedurl").equals("pre-signed url"));
    }

    @Test
    public void testGetUpdatedPayloadForIncomingMessage() {
        String payload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("pre-signed url"));
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpf s3 location"));
        MessageUtils.updateNestedPayloadForMessage(payload, PAYLOAD_SCHEMA_NAME, updatedPayload)
                .test()
                .assertNoErrors()
                .assertValue(value -> value.equals(updatedPayload));
    }

    @Test
    public void testGetPayloadToUpdateForIncomingErrorMessage() {
        String initiatingPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("pre-signed url"));
        int numNestedErrorPayloads = 0;
        String payload = MPFBaseUtil.createMockNestedErrorPayload(numNestedErrorPayloads, initiatingPayload,
                DECIDER_MESSAGE_TYPE_PRESIGNED_URL);
        MessageUtils.getNestedPayloadToUpdateForMessage(payload, ERROR_MESSAGE_PAYLOAD_SCHEMA)
                .test()
                .assertNoErrors()
                .assertValue(value -> value.getRight().equals(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME))
                .assertValue(value -> value.getLeft().get("mypresignedurl").equals("pre-signed url"));
    }

    @Test
    public void testGetPayloadToUpdateForIncomingErrorMessageNullInitiatingPayload() {
        int numNestedErrorPayloads = 0;
        String payload = MPFBaseUtil.createMockNestedErrorPayload(numNestedErrorPayloads, null,
                DECIDER_MESSAGE_TYPE_PRESIGNED_URL);
        MessageUtils.getNestedPayloadToUpdateForMessage(payload, ERROR_MESSAGE_PAYLOAD_SCHEMA)
                .test()
                .assertNoErrors()
                .assertValue(value -> value.getRight().equals(ERROR_MESSAGE_PAYLOAD_SCHEMA))
                .assertValue(value -> ((Map<String, Object>) value.getLeft().get("data"))
                        .get("initiatingMessageType").equals(DECIDER_MESSAGE_TYPE_PRESIGNED_URL));
    }

    @Test
    public void testGetUpdatedPayloadForIncomingErrorMessage() {
        String initiatingPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("pre-signed url"));
        int numNestedErrorPayloads = 0;
        String payload = MPFBaseUtil.createMockNestedErrorPayload(numNestedErrorPayloads, initiatingPayload,
                DECIDER_MESSAGE_TYPE_PRESIGNED_URL);
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpf s3 location"));
        MessageUtils.updateNestedPayloadForMessage(payload, ERROR_MESSAGE_PAYLOAD_SCHEMA,
                        updatedPayload)
                .test()
                .assertNoErrors()
                .assertValue(value -> MPFBaseUtil.getNestedInitiatingPayload(numNestedErrorPayloads, value)
                        .equals(updatedPayload));
    }

    @Test
    public void testGetPayloadToUpdateForIncomingFowardingMessage() {
        ForwardingOutboundMpfMessageV1 forwardingMessagePayload = new ForwardingOutboundMpfMessageV1();
        forwardingMessagePayload.setData(
                new com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.Data()
                        .withDestinationTLRegion(OTHER_REGION)
                        .withPresignedS3MessageFile("s3MessageFile")
        );
        Message message = MPFBaseUtil.createMockActivityMessage(contextLogger, new MPFBaseUtil.MessagePayload().withId("forwardingId"));
        String payload = Json.encode(forwardingMessagePayload);
        MPFS3Helper mpfs3Helper = mock(MPFS3Helper.class);
        String messageAsStringWithAdditionalFields =
                MPFBaseUtil.createMockV2MessageJsonStringWithAdditionalFields(message);
        Mockito.when(mpfs3Helper.getMPFMessageFromS3Transfer(anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(messageAsStringWithAdditionalFields));
        MessageUtils.getPayloadToUpdateForForwardingMessage(payload,
                        MultiRegionMessageUtils.FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX,
                        contextLogger, mpfs3Helper)
                .test()
                .assertNoErrors()
                .assertValue(value -> value.getLeft().get("id").equals("forwardingId"))
                .assertValue(value -> value.getRight().equals("app-name:payload:v1"));
    }

    @Test
    public void testGetUpdatedPayloadForIncomingForwardingMessage() {
        Message message = MPFBaseUtil.createMockActivityMessage(contextLogger);
        ForwardingOutboundMpfMessageV1 forwardingMessagePayload = new ForwardingOutboundMpfMessageV1();
        forwardingMessagePayload.setData(
                new com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.Data()
                        .withDestinationTLRegion(OTHER_REGION)
                        .withAppS3Message(Json.encode(message))
        );
        String payload = Json.encode(forwardingMessagePayload);
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpf s3 location"));
        MPFS3Helper mpfs3Helper = mock(MPFS3Helper.class);
        String messageAsStringWithAdditionalFields =
                MPFBaseUtil.createMockV2MessageJsonStringWithAdditionalFields(message);
        Mockito.when(mpfs3Helper.getMPFMessageFromS3Transfer(anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(messageAsStringWithAdditionalFields));
        Mockito.when(mpfs3Helper.putObjectAsBytes(anyString(), any(), any(S3TypeEnum.class)))
                .thenReturn(Completable.complete());
        MessageUtils.getUpdatedPayloadForForwardingMessage(payload,
                        MultiRegionMessageUtils.FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX,
                        updatedPayload, contextLogger, mpfs3Helper)
                .test()
                .assertNoErrors()
                .assertValue(value -> {
                    String messageString = Json.decodeValue(value, ForwardingOutboundMpfMessageV1.class)
                            .getData().getAppS3Message();
                    String innerPayload = Json.decodeValue(messageString, Message.class).getPayload();
                    return innerPayload.equals(updatedPayload) ;
                } );
    }

    @Test
    public void testGetUpdatedPayloadForIncomingPresignedForwardingMessage() {
        Message message = MPFBaseUtil.createMockActivityMessage(contextLogger);
        ForwardingOutboundMpfMessageV1 forwardingMessagePayload = new ForwardingOutboundMpfMessageV1();
        forwardingMessagePayload.setData(
                new com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.Data()
                        .withDestinationTLRegion(OTHER_REGION)
                        .withPresignedS3MessageFile("s3Mpf")
        );
        String payload = Json.encode(forwardingMessagePayload);
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpf s3 location"));
        MPFS3Helper mpfs3Helper = mock(MPFS3Helper.class);
        String messageAsStringWithAdditionalFields =
                MPFBaseUtil.createMockV2MessageJsonStringWithAdditionalFields(message);
        Mockito.when(mpfs3Helper.getMPFMessageFromS3Transfer(anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(messageAsStringWithAdditionalFields));
        Mockito.when(mpfs3Helper.putObjectAsBytes(anyString(), any(), any(S3TypeEnum.class)))
                .thenReturn(Completable.complete());
        MessageUtils.getUpdatedPayloadForForwardingMessage(payload,
                        MultiRegionMessageUtils.FORWARDING_OUTBOUND_MESSAGE_PAYLOAD_SCHEMA_PREFIX,
                        updatedPayload, contextLogger, mpfs3Helper)
                .test()
                .assertNoErrors();
        verify(mpfs3Helper, times(1)).putObjectAsBytes(anyString(), any(), any(S3TypeEnum.class));
    }

    @Test
    public void testGetPayloadToUpdateForIncomingNestedErrorMessage() {
        String initiatingPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("pre-signed url"));
        int numNestedErrorPayloads = 2;
        String payload = MPFBaseUtil.createMockNestedErrorPayload(numNestedErrorPayloads, initiatingPayload,
                DECIDER_MESSAGE_TYPE_PRESIGNED_URL);
        MessageUtils.getNestedPayloadToUpdateForMessage(payload, ERROR_MESSAGE_PAYLOAD_SCHEMA)
                .test()
                .assertNoErrors()
                .assertValue(value -> value.getRight().equals(PRESIGNED_URL_PAYLOAD_SCHEMA_NAME))
                .assertValue(value -> value.getLeft().get("mypresignedurl").equals("pre-signed url"));
    }

    @Test
    public void testGetUpdatedPayloadForIncomingNestedErrorMessage() {
        String initiatingPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("pre-signed url"));
        int numNestedErrorPayloads = 4;
        String payload = MPFBaseUtil.createMockNestedErrorPayload(numNestedErrorPayloads, initiatingPayload,
                DECIDER_MESSAGE_TYPE_PRESIGNED_URL);
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpf s3 location"));
        MessageUtils.updateNestedPayloadForMessage(payload, ERROR_MESSAGE_PAYLOAD_SCHEMA,
                        updatedPayload)
                .test()
                .assertNoErrors()
                .assertValue(value -> MPFBaseUtil.getNestedInitiatingPayload(numNestedErrorPayloads, value)
                        .equals(updatedPayload));
    }

    @Test
    public void testGetPayloadToUpdateForOutgoingTimerMessageError_errorFromRedisOperation() {
        String initiatingPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("pre-signed url"));
        int numNestedErrorPayloads = 1;
        String payload = MPFBaseUtil.createMockNestedErrorPayload(numNestedErrorPayloads, initiatingPayload,
                DECIDER_MESSAGE_TYPE_PRESIGNED_URL);
        Message message = MPFBaseUtil.createMockTimerMessageError(contextLogger, payload, mock(TranslateClient.class));

        String mockErrorMsg = "mock error msg";
        when(mpfConfigRetriever.getConfigForMessageType(getMPFDeciderErrorMessageTypeFQN()))
                .thenReturn(Single.error(new ServiceTemporaryUnavailableException(mockErrorMsg)));

        MessageUtils.getPayloadToUpdateForOutgoingMessage(message)
                .test()
                .assertError(ServiceTemporaryUnavailableException.class)
                .assertErrorMessage(mockErrorMsg);
    }

    @Test
    public void testGetNestedPayloadToUpdateForErrorMessage_errorFromRedisOperation() {
        String initiatingPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("pre-signed url"));
        int numNestedErrorPayloads = 1;
        String payload = MPFBaseUtil.createMockNestedErrorPayload(numNestedErrorPayloads, initiatingPayload,
                DECIDER_MESSAGE_TYPE_PRESIGNED_URL);

        String mockErrorMsg = "mock error msg";
        when(mpfConfigRetriever.getConfigForMessageType(getMPFDeciderErrorMessageTypeFQN()))
                .thenReturn(Single.error(new ServiceTemporaryUnavailableException(mockErrorMsg)));

        MessageUtils.getNestedPayloadToUpdateForMessage(payload, ERROR_MESSAGE_PAYLOAD_SCHEMA)
                .test()
                .assertError(ServiceTemporaryUnavailableException.class)
                .assertErrorMessage(mockErrorMsg);
    }

    @Test
    public void testUpdateNestedPayloadForErrorMessage_errorFromRedisOperation() {
        String initiatingPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("pre-signed url"));
        int numNestedErrorPayloads = 0;
        String payload = MPFBaseUtil.createMockNestedErrorPayload(numNestedErrorPayloads, initiatingPayload,
                DECIDER_MESSAGE_TYPE_PRESIGNED_URL);
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpf s3 location"));

        String mockErrorMsg = "mock error msg";
        when(mpfConfigRetriever.getConfigForMessageType(DECIDER_MESSAGE_TYPE_PRESIGNED_URL))
                .thenReturn(Single.error(new ServiceTemporaryUnavailableException(mockErrorMsg)));

        MessageUtils.updateNestedPayloadForMessage(payload, ERROR_MESSAGE_PAYLOAD_SCHEMA,
                        updatedPayload)
                .test()
                .assertError(ServiceTemporaryUnavailableException.class)
                .assertErrorMessage(mockErrorMsg);
    }

    @Test
    public void testGetUpdatedPayloadForOutgoingMessage_errorFromRedisOperation() {
        Message message = MPFBaseUtil.createMockTimerMessage(contextLogger, MPFBaseUtil
                .createMockTlObjectWithPresignedUrls("pre-signed url"));
        String updatedPayload = Json.encode(MPFBaseUtil.createMockTlObjectWithPresignedUrls("mpf s3 location"));

        String mockErrorMsg = "mock error msg";
        when(mpfConfigRetriever.getConfigForMessageType(FACT_MESSAGE_TYPE))
                .thenReturn(Single.error(new ServiceTemporaryUnavailableException(mockErrorMsg)));

        MessageUtils.getUpdatedPayloadForOutgoingMessage(message, updatedPayload)
                .test()
                .assertError(ServiceTemporaryUnavailableException.class)
                .assertErrorMessage(mockErrorMsg);
    }

    @Test
    public void testGetParentProcessingId() {
        assertEquals(Optional.empty(), getParentProcessingId(null));
        assertEquals(Optional.empty(), getParentProcessingId(List.of()));
        assertEquals(Optional.empty(), getParentProcessingId(List.of(new MessageStackEntry())));
        assertEquals(Optional.of("id"), getParentProcessingId(List.of(new MessageStackEntry()
                .withMessageProcessingId("id"))));
    }

    @Test
    public void testValidateMessageOptions() {
        try {
            MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(CURRENT_TL_REGION);
            MessageUtils.validateMessageOptions(messageOptions, List.of(), contextLogger);
            MessageUtils.validateMessageOptions(messageOptions, List.of(OTHER_REGION, CURRENT_TL_REGION),
                    contextLogger);
        } catch (Exception exception) {
            fail(exception.getMessage());
        }
        try {
            MessageOptions messageOptions = new AdminMessageOptions().withDestinationRegion(CURRENT_AWS_REGION);
            MessageUtils.validateMessageOptions(messageOptions, List.of(OTHER_REGION, CURRENT_TL_REGION),
                    contextLogger);
            fail();
        } catch (Exception ignored) {
        }
    }

    @Test
    public void testCreateMessageWithUniqueHeaders() {
        List<MessageStackEntry> stackEntries = List.of();
        HeadersInternalRequestHeaderV2 header = MPFBaseUtil.createMockHeadersInternalRequestHeaderV2();
        header.setStack(new HashMap<>());
        String parentProcessingId = Guid.type1();
        Message messageOne = MessageUtils.createNewMessage(stackEntries, header, contextLogger, parentProcessingId);
        Message messageTwo = MessageUtils.createNewMessage(stackEntries, header, contextLogger, parentProcessingId);
        messageOne.getContext().getHeaders().getContext().setAuthzToken(null);
        messageOne.getContext().getHeaders().setLicensePlate(null);
        messageOne.getContext().getHeaders().setStack(null);

        assertNotEquals(messageOne.getContext().getHeaders().getContext().getAuthzToken(), messageTwo.getContext().getHeaders().getContext().getAuthzToken());
        assertNotEquals(messageOne.getContext().getHeaders().getLicensePlate(), messageTwo.getContext().getHeaders().getLicensePlate());
        assertNotEquals(messageOne.getContext().getHeaders().getStack(), messageTwo.getContext().getHeaders().getStack());
        assertEquals(parentProcessingId, messageOne.getParentProcessingId());
        assertEquals(parentProcessingId, messageTwo.getParentProcessingId());
    }

    @Test
    public void testCreateResponseMessageWithPartitionGroupConfig() {
        PartitionGroupConfiguration partitionGroupConfig = new PartitionGroupConfiguration()
                .withPartitionGroupName(PARTITION_GROUP_NAME2)
                .withResponsePartitionGroupName(PARTITION_GROUP_NAME)
                .withFailOnInvalidPartitionGroup(true)
                .withPartitionKey(PARTITION_KEY2)
                .withResponsePartitionKey(PARTITION_KEY);
        MessageRequestDetail messageRequestDetail = new MessageRequestDetail()
                .withRequestPartitionGroupConfiguration(partitionGroupConfig);

        // both specified on handler return and request, use fields from request
        Message responseMessage = createResponseMessage(partitionGroupConfig, messageRequestDetail);
        assertEquals(PARTITION_GROUP_NAME, responseMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals(PARTITION_KEY, responseMessage.getPartitionGroupConfiguration().getPartitionKey());

        // both specified on handler return, neither on request, still use request
        responseMessage = createResponseMessage(partitionGroupConfig, new MessageRequestDetail());
        assertNull(responseMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertNull(responseMessage.getPartitionGroupConfiguration().getPartitionKey());

        // neither specified on handler return, both on request, use fields from request
        responseMessage = createResponseMessage(new PartitionGroupConfiguration(), messageRequestDetail);
        assertEquals(PARTITION_GROUP_NAME, responseMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertEquals(PARTITION_KEY, responseMessage.getPartitionGroupConfiguration().getPartitionKey());

        // neither specified on handler return, only name on request, use fields from request
        messageRequestDetail.getRequestPartitionGroupConfiguration().setResponsePartitionKey(null);
        responseMessage = createResponseMessage(new PartitionGroupConfiguration(), messageRequestDetail);
        assertEquals(PARTITION_GROUP_NAME, responseMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertNull(responseMessage.getPartitionGroupConfiguration().getPartitionKey());
        messageRequestDetail.getRequestPartitionGroupConfiguration().setResponsePartitionKey(PARTITION_KEY);

        // neither specified on handler return, neither on request, neither set
        responseMessage = createResponseMessage(new PartitionGroupConfiguration(), new MessageRequestDetail());
        assertNull(responseMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertNull(responseMessage.getPartitionGroupConfiguration().getPartitionKey());

        // not specified on handler return and null request details, neither set
        responseMessage = createResponseMessage(new PartitionGroupConfiguration(), null);
        assertNull(responseMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertNull(responseMessage.getPartitionGroupConfiguration().getPartitionKey());

        // not specified on handler return and null request details, neither set
        responseMessage = createResponseMessage(null, new MessageRequestDetail());
        assertNull(responseMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertNull(responseMessage.getPartitionGroupConfiguration().getPartitionKey());

        // nulls on both handler and request, neither set
        responseMessage = createResponseMessage(null, null);
        assertNull(responseMessage.getPartitionGroupConfiguration().getPartitionGroupName());
        assertNull(responseMessage.getPartitionGroupConfiguration().getPartitionKey());
    }

    @Test
    public void testTrimLicensePlate() {
        List<MessageStackEntry> stackEntries = List.of();
        HeadersInternalRequestHeaderV2 header = MPFBaseUtil.createMockHeadersInternalRequestHeaderV2();
        header.setLicensePlate("pn17La");
        for (int i = 0; i < 105; i++) {
            header.setLicensePlate(new LogLicensePlate(header.getLicensePlate()).generateChildLicensePlate());
        }
        String[] segments = header.getLicensePlate().split(LICENSE_PLATE_DELIMITER);
        assertEquals(106, segments.length);
        Message message = MessageUtils.createNewMessage(stackEntries, header, contextLogger, Guid.type1());
        MessageUtils.trimLicensePlateIfNeeded(message, moduleContext, contextLogger);
        String[] updatedSegments = message.getContext().getHeaders().getLicensePlate().split(LICENSE_PLATE_DELIMITER);
        assertEquals(MAX_NUM_OF_LP_SEGMENTS_DEFAULT, updatedSegments.length);
    }

    @Test
    public void testTrimLicensePlateLength50() {
        List<MessageStackEntry> stackEntries = List.of();
        HeadersInternalRequestHeaderV2 header = MPFBaseUtil.createMockHeadersInternalRequestHeaderV2();
        header.setLicensePlate("pn17La");
        for (int i = 0; i < 99; i++) {
            header.setLicensePlate(new LogLicensePlate(header.getLicensePlate()).generateChildLicensePlate());
        }
        String[] segments = header.getLicensePlate().split(LICENSE_PLATE_DELIMITER);
        assertEquals(MAX_NUM_OF_LP_SEGMENTS_DEFAULT, segments.length);
        Message message = MessageUtils.createNewMessage(stackEntries, header, contextLogger, Guid.type1());
        MessageUtils.trimLicensePlateIfNeeded(message, moduleContext, contextLogger);
        String[] updatedSegments = message.getContext().getHeaders().getLicensePlate().split(LICENSE_PLATE_DELIMITER);
        assertEquals(MAX_NUM_OF_LP_SEGMENTS_DEFAULT, updatedSegments.length);
        assertArrayEquals(segments, updatedSegments);
    }

    @Test
    public void testTrimLicensePlateDifferentConfig() {
        List<MessageStackEntry> stackEntries = List.of();
        HeadersInternalRequestHeaderV2 header = MPFBaseUtil.createMockHeadersInternalRequestHeaderV2();
        header.setLicensePlate("pn17La");
        for (int i = 0; i < 65; i++) {
            header.setLicensePlate(new LogLicensePlate(header.getLicensePlate()).generateChildLicensePlate());
        }
        String[] segments = header.getLicensePlate().split(LICENSE_PLATE_DELIMITER);
        assertEquals(66, segments.length);
        Message message = MessageUtils.createNewMessage(stackEntries, header, contextLogger, Guid.type1());

        Map<String, Object> configmap = Map.of(MAX_NUMBER_OF_LICENSE_PLATE_SEGMENTS, 40);
        when(moduleContext.getConfigMap()).thenReturn(configmap);

        MessageUtils.trimLicensePlateIfNeeded(message, moduleContext, contextLogger);
        String[] updatedSegments = message.getContext().getHeaders().getLicensePlate().split(LICENSE_PLATE_DELIMITER);
        assertEquals(40, updatedSegments.length);
    }

    @Test
    public void testTrimLicensePlateNull() {
        List<MessageStackEntry> stackEntries = List.of();
        HeadersInternalRequestHeaderV2 header = MPFBaseUtil.createMockHeadersInternalRequestHeaderV2();
        header.setLicensePlate(null);
        Message message = MessageUtils.createNewMessage(stackEntries, header, contextLogger, Guid.type1());
        MessageUtils.trimLicensePlateIfNeeded(message, moduleContext, contextLogger);
        MessageUtils.trimLicensePlateIfNeeded(header, moduleContext, contextLogger);
        assertEquals("", MessageUtils.trimLicensePlate(contextLogger, null));
    }

    @Test
    public void testUpdateContextualOwnerForResponseMessage() {
        String originalContextualOwner = "contextualOwnerA";
        String newContextualOwner = "contextualOwnerB";

        HeadersInternalRequestHeaderV2 mockMsgHeaders = new HeadersInternalRequestHeaderV2()
                .withContextualOwner(newContextualOwner);

        MPFIntermediateMessageV2 intermediateMsg = new MPFIntermediateMessageV2(new Message())
                .withContextLogger(contextLogger)
                .withUpdatedHeader(mockMsgHeaders);
        intermediateMsg.setOriginalContextualOwner(originalContextualOwner);

        MessageUtils.updateContextualOwnerForResponseMessage(intermediateMsg);

        assertEquals(originalContextualOwner, intermediateMsg.getUpdatedHeader().getContextualOwner());
    }

    @Test
    public void testUpdateAuthzTokenForResponseMessage() {
        String originalAuthzToken = "authzTokenA";
        String newAuthzToken = "authzTokenB";

        HeadersInternalRequestHeaderV2 mockMsgHeaders = new HeadersInternalRequestHeaderV2()
                .withContext(new HeaderContextV2().withAuthzToken(newAuthzToken));

        MPFIntermediateMessageV2 intermediateMsg = new MPFIntermediateMessageV2(new Message())
                .withContextLogger(contextLogger)
                .withUpdatedHeader(mockMsgHeaders);
        intermediateMsg.setOriginalAuthzToken(originalAuthzToken);

        MessageUtils.updateAuthzTokenForResponseMessage(intermediateMsg);

        assertEquals(originalAuthzToken, intermediateMsg.getUpdatedHeader().getContext().getAuthzToken());
    }

    @Test
    public void testUpdateContextualOwnerForResponseMessage_UpdatedHeadersMissing() {
        String originalContextualOwner = "contextualOwnerA";
        String newContextualOwner = "contextualOwnerB";

        HeadersInternalRequestHeaderV2 mockMsgHeaders = MPFBaseUtil.createMockHeadersInternalRequestHeader();
        mockMsgHeaders.setContextualOwner(newContextualOwner);

        MPFIntermediateMessageV2 intermediateMsg = new MPFIntermediateMessageV2(
                new Message()
                        .withContext(new MessageContext().withHeaders(mockMsgHeaders)))
                .withContextLogger(contextLogger);
        intermediateMsg.setOriginalContextualOwner(originalContextualOwner);

        MessageUtils.updateContextualOwnerForResponseMessage(intermediateMsg);

        assertNotNull(intermediateMsg.getUpdatedHeader());
        assertEquals(originalContextualOwner, intermediateMsg.getUpdatedHeader().getContextualOwner());
        assertEquals(intermediateMsg.getUpdatedHeader(), mockMsgHeaders.withContextualOwner(originalContextualOwner));
    }

    @Test
    public void testUpdateAuthzTokenForResponseMessage_UpdatedHeadersMissing() {
        String originalAuthzToken = "authzTokenA";
        String newAuthzToken = "authzTokenB";

        HeadersInternalRequestHeaderV2 mockMsgHeaders = MPFBaseUtil.createMockHeadersInternalRequestHeader();
        mockMsgHeaders.setContext(new HeaderContextV2().withAuthzToken(newAuthzToken));

        MPFIntermediateMessageV2 intermediateMsg = new MPFIntermediateMessageV2(
                new Message()
                        .withContext(new MessageContext().withHeaders(mockMsgHeaders)))
                .withContextLogger(contextLogger);
        intermediateMsg.setOriginalAuthzToken(originalAuthzToken);

        MessageUtils.updateAuthzTokenForResponseMessage(intermediateMsg);

        assertNotNull(intermediateMsg.getUpdatedHeader());
        assertEquals(originalAuthzToken, intermediateMsg.getUpdatedHeader().getContext().getAuthzToken());
        assertEquals(intermediateMsg.getUpdatedHeader(), mockMsgHeaders.withContext(new HeaderContextV2().withAuthzToken(originalAuthzToken)));
    }

    @Test
    public void testDoesMessageFileExistInS3() {
        Message mockMessageWithS3VersionId = MPFBaseUtil.createMockNotificationMessage(contextLogger).withS3VersionId(VERSION_ID);
        assertTrue(MessageUtils.doesMessageFileExistInS3(mockMessageWithS3VersionId));

        Message mockMessageWithoutS3VersionId = MPFBaseUtil.createMockNotificationMessage(contextLogger).withS3VersionId(null);
        assertFalse(MessageUtils.doesMessageFileExistInS3(mockMessageWithoutS3VersionId));
    }

    @Test
    public void testContainsUUID() {
        String inputWithUUID = "mpf-test:top-level-decider-messageService-PROCESS-248c7ef4-11a1-11f1-83f2-5d66d4f4be0c";
        assertTrue(MessageUtils.containsUUID(inputWithUUID));

        String inputWithoutUUID = "mpf-test:top-level-decider-messageService";
        assertFalse(MessageUtils.containsUUID(inputWithoutUUID));
    }

    @Test
    public void testBuildSpanOperationInfo() {
        String processingId = "test-processing-id";
        HeadersInternalRequestHeaderV2 mockHeaders = MPFBaseUtil.createMockHeadersInternalRequestHeaderV2();
        mockHeaders.getContext().setOwnerId("test-owner-id");
        mockHeaders.setContextualOwner("test-contextual-owner");
        mockHeaders.setLicensePlate("test-lp");

        Message message = new Message()
                .withMessageType("test-message-type")
                .withMessageService("test-message-service")
                .withMessageProcessingId(processingId)
                .withContext(new MessageContext().withHeaders(mockHeaders));

        when(moduleContext.getModuleName()).thenReturn("test-module");
        when(moduleContext.getApplicationName()).thenReturn("test-app");
        when(moduleContext.getApplicationId()).thenReturn("test-app-id");
        when(moduleContext.getDeploymentName()).thenReturn("test-deployment");
        when(moduleContext.getManifestId()).thenReturn("test-manifest");

        TraceMessageOperationInformation result = MessageUtils.buildSpanOperationInfo(
                message, moduleContext, OperationInformation.SpanOperationType.SEND_MESSAGE);

        assertNotNull(result);
        assertEquals(OperationInformation.SpanOperationType.SEND_MESSAGE, result.getSpanOperationType());
        assertEquals("test-message-type", result.getOperationIdentifier());
        assertEquals(processingId, result.getMsgProcessingIdentifier());
        assertEquals("test-module", result.getModuleName());
        assertEquals("test-app", result.getApplicationName());
        assertEquals("test-app-id", result.getApplicationId());
        assertEquals("test-deployment", result.getDeploymentId());
        assertEquals("test-manifest", result.getManifestId());
        assertEquals("test-owner-id", result.getOwnerId());
        assertEquals("test-contextual-owner", result.getContextualOwnerId());
        assertEquals("test-lp", result.getLicensePlate());
        assertEquals("test-message-service", result.getMessageService());
        assertEquals("test-message-type", result.getMessageType());
        assertEquals(mockHeaders, result.getInternalRequestHeaders());
    }

    @Test
    public void testInitiateSpan_TracingEnabled() {
        TLOpenTelemetryClientVertxImpl otelClient = mock(TLOpenTelemetryClientVertxImpl.class);
        TraceMessageOperationInformation opInfo = new TraceMessageOperationInformation();
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2().withEnableTracing(true);
        TLOperation mockOperation = mock(TLOperation.class);

        when(otelClient.sendMessage(eq(opInfo), eq(TracingPolicy.ALWAYS)))
                .thenReturn(Try.success(mockOperation));

        Try<TLOperation> result = MessageUtils.initiateSpan(otelClient, contextLogger, opInfo, headers);

        assertTrue(result.isSuccess());
        assertEquals(mockOperation, result.get());
        verify(otelClient, times(1)).sendMessage(opInfo, TracingPolicy.ALWAYS);
    }

    @Test
    public void testInitiateSpan_TracingDisabled() {
        TLOpenTelemetryClientVertxImpl otelClient = mock(TLOpenTelemetryClientVertxImpl.class);
        TraceMessageOperationInformation opInfo = new TraceMessageOperationInformation();
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2().withEnableTracing(false); // or null
        TLOperation mockOperation = mock(TLOperation.class);

        when(otelClient.sendMessage(eq(opInfo), eq(TracingPolicy.PROPAGATE)))
                .thenReturn(Try.success(mockOperation));

        Try<TLOperation> result = MessageUtils.initiateSpan(otelClient, contextLogger, opInfo, headers);

        assertTrue(result.isSuccess());
        assertEquals(mockOperation, result.get());
        verify(otelClient, times(1)).sendMessage(opInfo, TracingPolicy.PROPAGATE);
    }

    @Test
    public void testEndSpan_Success() {
        TLOpenTelemetryClientVertxImpl otelClient = mock(TLOpenTelemetryClientVertxImpl.class);
        TraceMessageOperationInformation opInfo = new TraceMessageOperationInformation();
        TLOperation mockOperation = mock(TLOperation.class);
        Throwable failureTrace = new RuntimeException("Business logic failed");

        when(otelClient.endMessageSending(mockOperation, opInfo, failureTrace))
                .thenReturn(Try.success(null));

        Try<Void> result = MessageUtils.endSpan(otelClient, contextLogger, mockOperation, opInfo, failureTrace);

        assertTrue(result.isSuccess());
        verify(otelClient, times(1)).endMessageSending(mockOperation, opInfo, failureTrace);
    }

    @Test
    public void testUpdateBusinessObjectIfNeededWithNullBusinessObjectDoesNothing() {
        String existingBusinessObject = "existingBusinessObject";
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2()
                .withBusinessObject(existingBusinessObject);
        MessageOptions messageOptions = new MessageOptions()
                .withHeadersOverride(new EventClientRx.HeadersOverride().withBusinessObject(null));

        MessageUtils.updateBusinessObjectIfNeeded(header, messageOptions);

        assertEquals(existingBusinessObject, header.getBusinessObject());
    }

    @Test
    public void testUpdateBusinessObjectIfNeededWithEmptyBusinessObjectSetsNull() {
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2()
                .withBusinessObject("existingBusinessObject");
        MessageOptions messageOptions = new MessageOptions()
                .withHeadersOverride(new EventClientRx.HeadersOverride().withBusinessObject(""));

        MessageUtils.updateBusinessObjectIfNeeded(header, messageOptions);

        assertNull(header.getBusinessObject());
    }

    @Test
    public void testUpdateBusinessObjectIfNeededWithBlankBusinessObjectSetsNull() {
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2()
                .withBusinessObject("existingBusinessObject");
        MessageOptions messageOptions = new MessageOptions()
                .withHeadersOverride(new EventClientRx.HeadersOverride().withBusinessObject("   "));

        MessageUtils.updateBusinessObjectIfNeeded(header, messageOptions);

        assertNull(header.getBusinessObject());
    }

    @Test
    public void testUpdateBusinessObjectIfNeededWithValueUpdatesBusinessObject() {
        String newBusinessObject = "newBusinessObject";
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        MessageOptions messageOptions = new MessageOptions()
                .withHeadersOverride(new EventClientRx.HeadersOverride().withBusinessObject(newBusinessObject));

        MessageUtils.updateBusinessObjectIfNeeded(header, messageOptions);

        assertEquals(newBusinessObject, header.getBusinessObject());
    }

    @Test
    public void testRequestResponseBusinessObjectOverrideShouldUpdateHeader() {
        String existingBusinessObject = "{\"key\":\"existingValue\"}";
        String responseBusinessObject = "{\"key\":\"modifiedValue\"}";

        Message requestMessage = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        HeadersInternalRequestHeaderV2 header =
                MPFBaseUtil.createMockHeadersInternalRequestHeader().withBusinessObject(existingBusinessObject);
        MessageOptions messageOptions = new MessageOptions()
                .withHeadersOverride(new EventClientRx.HeadersOverride().withBusinessObject(responseBusinessObject));

        Message responseMessage = RequestMessageUtils.createResponseMessage(contextLogger,
                        MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE, MPFBaseUtil.DECIDER_MESSAGE_SERVICE,
                        new MPFBaseUtil.MessagePayload(), requestMessage.getMessageProcessingId(),
                        requestMessage.getMessageProcessingStartedTime(), header, new PartitionGroupConfiguration(),
                        Optional.empty(), requestMessage.getStack(), requestMessage.createMessageRequestDetailForSelf(),
                        requestMessage.getS3MessageKey(), requestMessage.getTransactionObjectId(),
                        messageOptions, new MessageRetrialConfiguration(),
                        requestMessage.getStack().get(requestMessage.getStack().size() - 1).getMessageProcessingId(),
                        null)
                .blockingGet();

        assertEquals(responseBusinessObject, responseMessage.getContext().getHeaders().getBusinessObject());
    }

    @Test
    public void testRequestResponseBusinessObjectEmptyShouldClearHeader() {
        String existingBusinessObject = "{\"existing\":\"businessObject\"}";

        Message requestMessage = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        HeadersInternalRequestHeaderV2 header =
                MPFBaseUtil.createMockHeadersInternalRequestHeader().withBusinessObject(existingBusinessObject);
        MessageOptions messageOptions = new MessageOptions()
                .withHeadersOverride(new EventClientRx.HeadersOverride().withBusinessObject(""));

        Message responseMessage = RequestMessageUtils.createResponseMessage(contextLogger,
                        MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE, MPFBaseUtil.DECIDER_MESSAGE_SERVICE,
                        new MPFBaseUtil.MessagePayload(), requestMessage.getMessageProcessingId(),
                        requestMessage.getMessageProcessingStartedTime(), header, new PartitionGroupConfiguration(),
                        Optional.empty(), requestMessage.getStack(), requestMessage.createMessageRequestDetailForSelf(),
                        requestMessage.getS3MessageKey(), requestMessage.getTransactionObjectId(),
                        messageOptions, new MessageRetrialConfiguration(),
                        requestMessage.getStack().get(requestMessage.getStack().size() - 1).getMessageProcessingId(),
                        null)
                .blockingGet();

        assertNull(responseMessage.getContext().getHeaders().getBusinessObject());
    }

    @Test
    public void testRequestResponseWithoutOverrideShouldPreserveHeaderBusinessObject() {
        String existingBusinessObject = "{\"existing\":\"businessObject\"}";

        Message requestMessage = MPFBaseUtil.createMockDeciderMessage(contextLogger);
        HeadersInternalRequestHeaderV2 header =
                MPFBaseUtil.createMockHeadersInternalRequestHeader().withBusinessObject(existingBusinessObject);

        Message responseMessage = RequestMessageUtils.createResponseMessage(contextLogger,
                        MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE, MPFBaseUtil.DECIDER_MESSAGE_SERVICE,
                        new MPFBaseUtil.MessagePayload(), requestMessage.getMessageProcessingId(),
                        requestMessage.getMessageProcessingStartedTime(), header, new PartitionGroupConfiguration(),
                        Optional.empty(), requestMessage.getStack(), requestMessage.createMessageRequestDetailForSelf(),
                        requestMessage.getS3MessageKey(), requestMessage.getTransactionObjectId(),
                        new MessageOptions(), new MessageRetrialConfiguration(),
                        requestMessage.getStack().get(requestMessage.getStack().size() - 1).getMessageProcessingId(),
                        null)
                .blockingGet();

        assertEquals(existingBusinessObject, responseMessage.getContext().getHeaders().getBusinessObject());
    }

    /**
     * Creates an activity response message where partition group config and message request detail can be specified.
     *
     * @param handlerPartitionGroupConfiguration Partition group config specified in handler returning response
     * @param messageRequestDetail               Message request detail for response
     * @return Activity response message
     */
    private Message createResponseMessage(PartitionGroupConfiguration handlerPartitionGroupConfiguration,
                                          MessageRequestDetail messageRequestDetail) {

        String messageProcessingId = ACTIVITY_MESSAGE_SERVICE + "-PROCESS-id";
        Message baseResponseMessage = MPFBaseUtil.createMockActivityResponseMessage(contextLogger, messageProcessingId);
        return Try.of(() -> MessageUtils.createResponseMessage(contextLogger, baseResponseMessage.getMessageType(),
                baseResponseMessage.getMessageService(), new MPFBaseUtil.MessagePayload(),
                baseResponseMessage.getContext().getHeaders(), MPFBaseUtil.getActivityResponseMessageType(),
                messageProcessingId, baseResponseMessage.getMessageProcessingStartedTime(),
                baseResponseMessage.getS3MessageKey(), baseResponseMessage.getDestinationTLRegion(),
                baseResponseMessage.getOriginatingTLRegion(), handlerPartitionGroupConfiguration, Optional.empty(),
                baseResponseMessage.getStack(), messageRequestDetail, baseResponseMessage.getTransactionObjectId(),
                baseResponseMessage.getRetrialConfiguration(), baseResponseMessage.getParentProcessingId(), null))
                .orElseThrow(err -> new RuntimeException("Error creating response message", err));
    }
}
