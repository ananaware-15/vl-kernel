package com.tracelink.dnp.sdk.events;

import com.google.common.collect.Maps;
import com.networknt.schema.JsonSchemaException;
import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.TLEventHandlerReactive;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.configuration.BusinessContextConfiguration.Rule;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.authzclient.TLAuthzClient;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.DefaultContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData;
import com.tracelink.dnp.sdk.events.impl.IntermediateRequest;
import com.tracelink.dnp.sdk.exceptions.HandlerException;
import com.tracelink.dnp.sdk.health.check.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.logging.ContextKeys;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Counter;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static java.lang.String.format;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.junit.MatcherAssert.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@SuppressWarnings({"unchecked", "rawtypes"})
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({BackendRegistries.class, DefaultMetricRegistry.class, ApplicationHealthCheck.class,
        EventUtils.class, TLAuthzClient.class})
public class TLEventProcessorTest {

    private static final long TIMEOUT = 10000;
    private final ExecutorService threadPool = Executors.newFixedThreadPool(20);
    private final ModuleContext moduleContext = ModuleContext.builder().withModuleName("TLEventProcessorTest").build();
    private VaultKeyLoader vaultKeyLoader;

    @Mock
    private ContextLogger contextLogger;
    
    @Mock
    private TLOpaClient opaClient;

    @Mock
    private Counter processEventSuccess;

    @Mock
    private Counter processEventFailed;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(format("**** Begin Test %s", TLEventProcessorTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(format("**** End Test %s", TLEventProcessorTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Before
    public void setUp() throws Exception {
        PowerMockito.mockStatic(ApplicationHealthCheck.class);
        PowerMockito.when(ApplicationHealthCheck.isHealthy(anyInt())).thenReturn(true);
        contextLogger = PowerMockito.mock(ContextLogger.class);

        processEventSuccess = PowerMockito.mock(Counter.class);
        processEventFailed = PowerMockito.mock(Counter.class);

        vaultKeyLoader = mock(VaultKeyLoader.class);
        opaClient = mock(TLOpaClient.class);

        MetricTestUtils metricTestUtils = new MetricTestUtils();
        metricTestUtils.addCounter(processEventSuccess, "success");
        metricTestUtils.addCounter(processEventFailed, "failed");
        metricTestUtils.mockTimers();

        TLAuthzClient tlAuthzClient = PowerMockito.mock(TLAuthzClient.class);
        PowerMockito.when(tlAuthzClient.initialize(anyString(), anyString())).thenReturn(Maybe.just(tlAuthzClient));
        PowerMockito.whenNew(TLAuthzClient.class).withAnyArguments().thenReturn(tlAuthzClient);
    }

    @Test
    public void testConstructWithNullConfigEntries() {
        Map<String, Object> moduleConfigMap = Maps.newHashMap();
        moduleConfigMap.put("key1", "value1");
        moduleConfigMap.put("key2", "");
        moduleConfigMap.put("key3", null);

        Vertx vertx = mock(Vertx.class);
        TLEventHandlerGood handler = new TLEventHandlerGood();
        TLEventProcessor processor = TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(createEventHandlerData(handler))
                .withThreadPool(threadPool)
                .withModuleConfigMap(moduleConfigMap)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .withOpaClient(opaClient)
                .build()
                .blockingGet();

        assertNotNull("Processor must have been created.", processor);
    }

    @Test(timeout = TIMEOUT)
    public void testGetAnnotationInformationFailure() {
        Vertx vertx = mock(Vertx.class);
        TLEventHandlerBad badHandler = new TLEventHandlerBad();
        TLEventProcessor processor = TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(createEventHandlerData(badHandler))
                .withThreadPool(threadPool)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withOpaClient(opaClient)
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .build()
                .blockingGet();

        assertNotNull("Processor must have been created.", processor);

        // Test private method
        Try<Try<String>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "getAnnotationInformation"));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());

        Try<String> result = whiteBoxResult.get();
        assertTrue("Annotation processing should have failed", result.isFailure());
        assertTrue("Should through an IllegalArgumentException",
                result.getCause() instanceof IllegalArgumentException);
        assertTrue("Should contain 'no annotation' error message.",
                result.getCause().getMessage().toLowerCase().contains("no annotation"));
    }

    @Test(timeout = TIMEOUT)
    public void testGetAnnotationInformationSuccess() {
        Vertx vertx = mock(Vertx.class);
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(createEventHandlerData(goodHandler))
                .withThreadPool(threadPool)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .withOpaClient(opaClient)
                .build()
                .blockingGet();

        assertNotNull("Processor must have been created.", processor);

        // Test private method
        Try<Try<TLHandler>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "getAnnotationInformation"));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());

        Try<TLHandler> result = whiteBoxResult.get();
        assertTrue("Annotation processing should have succeeded", result.isSuccess());
        assertTrue("Should have input 'foo:bar:v1'",
                result.get().input().equalsIgnoreCase("foo:bar:v1"));
    }

    @Test(timeout = TIMEOUT)
    public void testExtractHeadersAndBuildContextSuccess() throws Exception {
        Vertx vertx = Vertx.vertx();
        WorldviewClientsCache.getInstance().init(vertx);
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(createEventHandlerData(goodHandler))
                .withThreadPool(threadPool)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .withOpaClient(opaClient)
                .build()
                .blockingGet();

        // Create dummy header
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();

        String eventId = UUID.randomUUID().toString();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());
        String eventName = "foo:bar:v1";
        header.withEventName(eventName)
//                .withEventVersion("1.0")
                .withLicensePlate("XXYY")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        assertNotNull("Processor must have been created.", processor);

        Message<String> event = mock(Message.class);
        when(event.headers()).thenReturn(headerMap);
        when(event.body()).thenReturn("DEMO PAYLOAD");

        SchemasRepo.getInstance(vertx, contextLogger).getSchemasFromResource(TLEventProcessorTest.class)
                .flatMapCompletable(m -> SchemasRepo.getInstance(vertx, contextLogger).putSchemasForApp("foo", m))
                .test()
                .assertNoErrors()
                .await(5, TimeUnit.SECONDS);

        // Test private method
        Try<Maybe<IntermediateRequest<String>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "extractHeadersAndBuildContext",
                        event, eventName));

        Assert.assertThat(whiteBoxResult.isSuccess(), is(true));

        Maybe<IntermediateRequest<String>> result = whiteBoxResult.get();

        result
                .doOnSuccess(r -> {
                    Assert.assertThat(r.handlerContext(), is(not(nullValue())));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertComplete();
    }

    @Test(timeout = TIMEOUT)
    public void testExtractHeadersAndBuildContextFailure() throws Exception {
        Vertx vertx = Vertx.vertx();
        WorldviewClientsCache.getInstance().init(vertx);

        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(createEventHandlerData(goodHandler))
                .withThreadPool(threadPool)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .withOpaClient(opaClient)
                .build()
                .blockingGet();

        // Create dummy header
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();

        String eventId = UUID.randomUUID().toString();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());
        String eventName = "foo:bar:v1";
        String eventName2 = "foo:bar:v2";
        header.withEventName(eventName)
//                .withEventVersion("1.0")
                .withLicensePlate("XXYY")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        assertNotNull("Processor must have been created.", processor);

        Message<String> event = mock(Message.class);
        when(event.headers()).thenReturn(headerMap);
        when(event.body()).thenReturn("DEMO PAYLOAD");

        SchemasRepo.getInstance(vertx, contextLogger).getSchemasFromResource(TLEventProcessorTest.class)
                .flatMapCompletable(m -> SchemasRepo.getInstance(vertx, contextLogger).putSchemasForApp("foo", m))
                .test()
                .assertNoErrors()
                .await(5, TimeUnit.SECONDS);

        // Test private method
        Try<Maybe<IntermediateRequest<String>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "extractHeadersAndBuildContext",
                        event, eventName2));

        Assert.assertThat(whiteBoxResult.isSuccess(), is(true));

        Maybe<IntermediateRequest<String>> result = whiteBoxResult.get();

        result
                .doOnError(e -> {
                    Assert.assertThat(e, is(instanceOf(HandlerException.class)));
                    HandlerException ex = (HandlerException) e;
                    assertNotNull("Error message must not be null", ex.getMessage());
                    assertTrue(((HandlerException) ex).getResponseMsg().contains("Failed to match topic"));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
    }

    @Test(timeout = TIMEOUT)
    public void testExtractHeadersAndBuildContextNullEventFailure() {
        Vertx vertx = mock(Vertx.class);
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(createEventHandlerData(goodHandler))
                .withThreadPool(threadPool)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .withOpaClient(opaClient)
                .build()
                .blockingGet();

        // Create dummy header
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();

        String eventId = UUID.randomUUID().toString();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName("foo:bar:v1")
//                .withEventVersion("1.0")
                .withLicensePlate("XXYY")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        assertNotNull("Processor must have been created.", processor);

        Message<String> event = mock(Message.class);
        when(event.headers()).thenReturn(headerMap);
        when(event.body()).thenReturn("DEMO PAYLOAD");

        // Test private method
        Try<Single<IntermediateRequest<String>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "extractHeadersAndBuildContext",
                        (Message<String>) null, "foo"));

        assertTrue("Private method invocation should fail", whiteBoxResult.isFailure());
        Throwable result = whiteBoxResult.getCause();
        assertEquals("Handler processing should return known error",
                NullPointerException.class.getSimpleName(),
                result.getClass().getSimpleName());
    }

    @Test(timeout = TIMEOUT)
    public void testExtractHeadersAndBuildContextNoHeaderFailure() {
        Vertx vertx = mock(Vertx.class);
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(createEventHandlerData(goodHandler))
                .withThreadPool(threadPool)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .withOpaClient(opaClient)
                .build()
                .blockingGet();

        // Create dummy header
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();

        String eventId = UUID.randomUUID().toString();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName("foo:bar:v1")
//                .withEventVersion("1.0")
                .withLicensePlate("XXYY")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("incorrectJsonFieldName", headerStr);

        assertNotNull("Processor must have been created.", processor);

        Message<String> event = mock(Message.class);
        when(event.headers()).thenReturn(headerMap);
        when(event.body()).thenReturn("DEMO PAYLOAD");

        // Test private method
        Try<Maybe<IntermediateRequest<String>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "extractHeadersAndBuildContext",
                        event, "foo:bar:v1"));

        Assert.assertThat(whiteBoxResult.isSuccess(), is(true));

        Maybe<IntermediateRequest<String>> result = whiteBoxResult.get();

        result
                .doOnError(ex -> {
                    assertEquals("Handler processing should return known error",
                            JsonSchemaException.class.getSimpleName(),
                            ((JsonSchemaException) ex).getClass().getSimpleName());
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(JsonSchemaException.class);
    }

    @Test(timeout = TIMEOUT)
    public void testExtractHeadersAndBuildContextBadHeaderFailure() {
        Vertx vertx = mock(Vertx.class);
        WorldviewClientsCache.getInstance().init(vertx);
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(createEventHandlerData(goodHandler))
                .withThreadPool(threadPool)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .withOpaClient(opaClient)
                .build()
                .blockingGet();

        // Create dummy header
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();

        String eventId = UUID.randomUUID().toString();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName("foo:bar:v1")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        assertNotNull("Processor must have been created.", processor);

        Message<String> event = mock(Message.class);
        when(event.headers()).thenReturn(headerMap);
        when(event.body()).thenReturn("DEMO PAYLOAD");

        // Test private method
        Try<Maybe<IntermediateRequest<String>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "extractHeadersAndBuildContext",
                        event, "foo:bar:v1"));

        Assert.assertThat(whiteBoxResult.isSuccess(), is(true));

        Maybe<IntermediateRequest<String>> result = whiteBoxResult.get();

        result
                .doOnError(r -> {
                    Assert.assertThat(r, is(instanceOf(SchemaValidationException.class)));
                    Assert.assertThat(r.getMessage(), containsString("validation-failed"));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(SchemaValidationException.class);
    }

    @Test(timeout = TIMEOUT)
    public void testInvokeHandlerSuccess() {
        String configJson = "{"
                + "\"s3bucket\":\"my-bucket\","
                + "\"logging\":{"
                + "  \"businessContext\":{"
                + "    \"HelloRequest\":["
                + "      {\"name\":\"msg\",\"expression\":\"$.message\"}"
                + "    ]"
                + "  }"
                + "}," +
                "\"initialOwner\":\"me\"}";
        JsonObject configObj = new JsonObject(configJson);

        Vertx vertx = mock(Vertx.class);
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(createEventHandlerData(goodHandler))
                .withThreadPool(threadPool)
                .withModuleConfigMap(configObj.getMap())
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withOpaClient(opaClient)
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .build()
                .blockingGet();

        // Create dummy header
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();

        String eventId = UUID.randomUUID().toString();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName("foo:bar:v1")
                .withLicensePlate("XXYY")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        assertNotNull("Processor must have been created.", processor);

        Message<String> event = mock(Message.class);
        when(event.headers()).thenReturn(headerMap);

        Context handlerContext = DefaultContext.builder()
                .withVertx(vertx)
                .withEventHeaders(header)
                .withLogger(contextLogger)
                .build();

        String requestPayload = "DEMO PAYLOAD";
        IntermediateRequest<String> request = Try.of(() -> Json.encode(new HelloRequest(requestPayload)))
                .map(payload -> IntermediateRequest.<String>builder()
                        .withEvent(event)
                        .withHandlerContext(handlerContext)
                        .withPayload(payload)
                        .build()
                ).orElseThrow(RuntimeException::new);

        // Test private method
        Try<Single<IntermediateRequest<HelloResponse>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "invokeHandler",
                        request, header.getEventName()));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());
        Single<IntermediateRequest<HelloResponse>> result = whiteBoxResult.get();
        assertNotNull("Handler processing should have succeeded", result);

        // Check response
        IntermediateRequest<HelloResponse> helloResponse = result.blockingGet();
        assertThat(helloResponse, is(not(nullValue())));
        assertThat(helloResponse.payload(), is(not(nullValue())));
        assertThat(helloResponse.payload().getMessage(), is("Hello:" + requestPayload));

        // Check for both info level logs
        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> strCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> objCaptor = ArgumentCaptor.forClass(String.class);
        // 'Before' log
        Mockito.verify(contextLogger, Mockito.times(1)).info(msgCaptor.capture(), strCaptor.capture(), objCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), containsString("handleEvent enter"));
        assertThat(strCaptor.getAllValues().get(0), is(header.getEventName()));
        assertThat(objCaptor.getAllValues().get(0), is(true));
        // 'After' log
        Mockito.verify(contextLogger, Mockito.times(1)).info(msgCaptor.capture(), strCaptor.capture());
        assertThat(msgCaptor.getValue(), containsString("handleEvent exit"));
        assertThat(msgCaptor.getValue(), containsString("success"));
        assertThat(strCaptor.getValue(), is(header.getEventName()));
        // Business context for HelloRequest (configured at top of test method)
        Mockito.verify(contextLogger, Mockito.times(1)).addContextParam(msgCaptor.capture(), strCaptor.capture());
        assertThat(msgCaptor.getValue(), is(ContextKeys.BUSINESS_CONTEXT));
        assertThat(strCaptor.getValue(), is("[\"msg:DEMO PAYLOAD\"]"));

        // Verify metrics count
        Mockito.verify(processEventSuccess).increment();
        Mockito.verify(processEventFailed, Mockito.times(0)).increment();
    }

    @Test(timeout = TIMEOUT)
    public void testInvokeHandlerRxSuccess() throws InterruptedException {

        Map<String, Object> moduleConfig = Map.of("logging",
                Map.of(ContextKeys.BUSINESS_CONTEXT,
                        Map.of(HelloRequest.class.getSimpleName(), List.of(new Rule("req", "$.message"), new Rule("hi", "$.hello[*].intValue")),
                                HelloResponse.class.getSimpleName(), List.of(new Rule("res", "$.message"), new Rule("hi", "$.hello[*].strValue")))));

        Vertx vertx = mock(Vertx.class);
        TLEventHandlerGoodRx goodHandler = new TLEventHandlerGoodRx();
        TLEventProcessor processor = TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(createEventHandlerData(goodHandler))
                .withThreadPool(threadPool)
                .withModuleConfigMap(moduleConfig)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withOpaClient(opaClient)
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .build()
                .blockingGet();

        // Create dummy header
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();

        String eventId = UUID.randomUUID().toString();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName("foo:bar:v1")
                .withLicensePlate("XXYY")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        assertNotNull("Processor must have been created.", processor);

        Message<String> event = mock(Message.class);
        when(event.headers()).thenReturn(headerMap);

        ContextLogger logger = PowerMockito.mock(ContextLogger.class);
        Context handlerContext = DefaultContext.builder()
                .withVertx(vertx)
                .withLogger(logger)
                .withEventHeaders(header).build();

        IntermediateRequest<String> request = Try.of(() -> Json.encode(new HelloRequest("DEMO PAYLOAD")))
                .map(payload -> IntermediateRequest.<String>builder()
                        .withEvent(event)
                        .withHandlerContext(handlerContext)
                        .withPayload(payload)
                        .build()
                ).orElseThrow(RuntimeException::new);

        SchemasRepo.getInstance(vertx, contextLogger).getSchemasFromResource(TLEventProcessorTest.class)
                .flatMapCompletable(m -> SchemasRepo.getInstance(vertx, contextLogger).putSchemasForApp("foo", m))
                .test()
                .assertNoErrors()
                .await(5, TimeUnit.SECONDS);

        // Test private method
        Try<Single<IntermediateRequest<HelloResponse>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor,
                        "invokeHandler", request, header.getEventName()));

        Single<IntermediateRequest<HelloResponse>> result = whiteBoxResult.get();
        assertNotNull("Handler processing should have succeeded", result);
        result
                .doOnSuccess(response -> {
                    assertNotNull("Invoke should have succeeded", response);
                    assertNotNull("Invoke should have payload", response.payload());
                    assertEquals("Message should match", "Hello:DEMO PAYLOAD",
                            response.payload().getMessage());
                })
                .test()
                .assertNoErrors()
                .dispose();
        vertx.close();

        ArgumentCaptor<String> ctxKeyCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> ctxValueCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger, Mockito.times(2)).addContextParam(ctxKeyCaptor.capture(), ctxValueCaptor.capture());
        assertThat(ctxKeyCaptor.getAllValues().stream().allMatch(key -> key.equals(ContextKeys.BUSINESS_CONTEXT)), is(true));
        List<String> values = ctxValueCaptor.getAllValues();
        assertThat(values.get(0), containsString("\"req:DEMO PAYLOAD\""));
        assertThat(values.get(1), containsString("\"res:Hello:DEMO PAYLOAD\""));
    }

    @Test(timeout = TIMEOUT)
    public void testInvokeHandlerThrowFailure() {
        Vertx vertx = Vertx.vertx();
        TLEventHandlerAlwaysThrow goodHandler = new TLEventHandlerAlwaysThrow();
        TLEventProcessor processor = TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(createEventHandlerData(goodHandler))
                .withThreadPool(threadPool)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withOpaClient(opaClient)
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .build()
                .blockingGet();

        processor.register();

        // Create dummy header
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();

        String eventId = UUID.randomUUID().toString();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName("foo:bar:v1")
                .withLicensePlate("XXYY")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        assertNotNull("Processor must have been created.", processor);

        Message<String> event = mock(Message.class);
        when(event.headers()).thenReturn(headerMap);

        Context handlerContext = DefaultContext.builder()
                .withVertx(vertx)
                .withEventHeaders(header)
                .withLogger(contextLogger)
                .build();

        IntermediateRequest<String> request = Try.of(() -> Json.encode(new HelloRequest("DEMO PAYLOAD")))
                .map(payload -> IntermediateRequest.<String>builder()
                        .withEvent(event)
                        .withHandlerContext(handlerContext)
                        .withPayload(payload)
                        .build()
                ).orElseThrow(RuntimeException::new);

        // Test private method
        Try<Single<IntermediateRequest<HelloResponse>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "invokeHandler",
                        request, header.getEventName()));

        Single<IntermediateRequest<HelloResponse>> result = whiteBoxResult.get();
        assertNotNull("Handler processing should have succeeded", result);

        result
                .doOnError(ex -> {
                    assertNotNull("Invoke should have error", ex.getCause());
                    assertTrue("Class should match", ex.getCause() instanceof HandlerException);
                    assertEquals("Exception should have known type", HandlerErrorCode._400_BAD_REQUEST.toString(),
                            ((HandlerException) ex.getCause()).getErrorCode());
                })
                .test()
                .dispose();
        vertx.close();
    }

    @Test(timeout = TIMEOUT)
    public void testInvokeHandlerRxThrowFailure() {
        Vertx vertx = Vertx.vertx();
        TLEventHandlerRxAlwaysThrow goodHandler = new TLEventHandlerRxAlwaysThrow();
        RxJavaPlugins.setIoSchedulerHandler(scheduler -> Schedulers.trampoline());
        TLEventProcessor processor = TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(createEventHandlerData(goodHandler))
                .withThreadPool(threadPool)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withOpaClient(opaClient)
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .build()
                .blockingGet();

        processor.register();

        // Create dummy header
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();

        String eventId = UUID.randomUUID().toString();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName("foo:bar:v1")
                .withLicensePlate("XXYY")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        assertNotNull("Processor must have been created.", processor);

        Message<String> event = mock(Message.class);
        when(event.headers()).thenReturn(headerMap);

        Context handlerContext = DefaultContext.builder()
                .withVertx(vertx)
                .withEventHeaders(header)
                .withLogger(contextLogger)
                .build();

        IntermediateRequest<String> request = Try.of(() -> Json.encode(new HelloRequest("DEMO PAYLOAD")))
                .map(payload -> IntermediateRequest.<String>builder()
                        .withEvent(event)
                        .withHandlerContext(handlerContext)
                        .withPayload(payload)
                        .build()
                ).orElseThrow(RuntimeException::new);

        // Test private method
        Try<Single<IntermediateRequest<HelloResponse>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor,
                        "invokeHandler", request, header.getEventName()));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());
        Single<IntermediateRequest<HelloResponse>> result = whiteBoxResult.get();
        assertNotNull("Handler processing should have succeeded", result);

        result
                .doOnError(ex -> {
                    assertNotNull("Invoke should have error", ex.getCause());
                    assertTrue("Class should match", ex.getCause() instanceof HandlerException);
                    assertEquals("Exception should have known type", HandlerErrorCode._400_BAD_REQUEST.toString(),
                            ((HandlerException) ex.getCause()).getErrorCode());
                })
                .test()
                .dispose();
        vertx.close();

        // Check for both info level logs
        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> val1Captor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> val2Captor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(2)).info(msgCaptor.capture(), val1Captor.capture(), val2Captor.capture());
        List<String> infoLogs = msgCaptor.getAllValues();
        assertThat(infoLogs.stream().filter(log -> log.contains("handleEvent enter")).count(), is(1L));
        assertThat(infoLogs.stream().filter(log -> log.contains("handleEvent exit") && log.contains("error")).count(), is(1L));
        assertThat(val1Captor.getAllValues().stream().allMatch(msg -> msg.equals(header.getEventName())), is(true));

        List<Object> val2s = val2Captor.getAllValues();
        assertThat(val2s.get(0), is(false));
        assertThat(val2s.get(1), is(TLEventHandlerAlwaysThrow.ERROR_MSG));
    }

    @Test(timeout = TIMEOUT)
    public void testHandlerFullPipeSuccess() throws InterruptedException {
        Vertx vertx = Vertx.vertx();
        WorldviewClientsCache.getInstance().init(vertx);
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(createEventHandlerData(goodHandler))
                .withThreadPool(threadPool)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .withOpaClient(opaClient)
                .build()
                .blockingGet();

        processor.register();

        // Create dummy header
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();

        String eventId = UUID.randomUUID().toString();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withAppName("foo")
                .withTimestamp(new Date().getTime());

        header.withEventName("foo:bar:v1")
//                .withEventVersion("1.0")
                .withLicensePlate("XXYY")
                .withDataspace("default")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        HelloRequest request = new HelloRequest("TEST FULL");
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap.getDelegate());

        assertNotNull("Processor must have been created.", processor);

        SchemasRepo.getInstance(vertx, contextLogger).getSchemasFromResource(TLEventProcessorTest.class)
                .flatMapCompletable(m -> SchemasRepo.getInstance(vertx, contextLogger).putSchemasForApp("foo", m))
                .test()
                .assertNoErrors()
                .await(5, TimeUnit.SECONDS);


        TestObserver<Message<Object>> observer = vertx.eventBus()
                .rxRequest(processor.getPrefix() + header.getEventName(), Json.encode(request), options)
                .test();

        List<List<Object>> events = observer.awaitDone(5, TimeUnit.SECONDS)
//                .assertComplete()
//                .assertNoErrors()
//                .assertNoTimeout()
//                .assertValueCount(1)
                .getEvents();

        Optional<Message<Object>> reply = events.stream()
                .filter(x -> x.size() > 0)
                .filter(x -> x.get(0) instanceof Message)
                .peek(list -> assertEquals("Should be one reply", 1, list.size()))
                .map(list -> list.get(0))
                .map(item -> (Message<Object>) item)
                .findAny();

        assertTrue("Must have reply", reply.isPresent());
        assertTrue("Must be of correct reply type", reply.get().body() instanceof String);

        MultiMap replyHeaders = reply.get().headers();
        String replyBodyStr = (String) reply.get().body();

        var optHeaders = Optional.ofNullable(replyHeaders.get("headerJson"));
        assertNotNull(optHeaders.get());
        JsonObject headers = new JsonObject(optHeaders.get());

        assertTrue("Must have valid headers", optHeaders.isPresent());
        assertFalse(headers.getBoolean("isErr"));
        vertx.close();
    }

    @Test
    public void testHandlerFullPipeHandlerExceptionFailure() throws InterruptedException {
        Vertx vertx = Vertx.vertx();
        WorldviewClientsCache.getInstance().init(vertx);
        TLEventHandlerAlwaysThrow badHandler = new TLEventHandlerAlwaysThrow();
        TLEventProcessor processor = TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(createEventHandlerData(badHandler))
                .withThreadPool(threadPool)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withOpaClient(opaClient)
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .build()
                .blockingGet();

        processor.register();

        // Create dummy header
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();

        String eventId = UUID.randomUUID().toString();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withAppName("foo")
                .withTimestamp(new Date().getTime());

        header.withEventName("foo:bar:v1")
//                .withEventVersion("1.0")
                .withLicensePlate("XXYY")
                .withDataspace("default")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        HelloRequest request = new HelloRequest("TEST FULL");
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap.getDelegate());

        assertNotNull("Processor must have been created.", processor);

        SchemasRepo.getInstance(vertx, contextLogger).getSchemasFromResource(TLEventProcessorTest.class)
                .test()
                .assertNoErrors()
                .await(5, TimeUnit.SECONDS);

        TestObserver<Message<Object>> observer = vertx.eventBus()
                .rxRequest(processor.getPrefix() + header.getEventName(), Json.encode(request), options)
                .test();

        List<List<Object>> events = observer.awaitDone(5, TimeUnit.SECONDS)
                .assertComplete()
                .assertNoErrors()
                .assertNoTimeout()
                .assertValueCount(1)
                .getEvents();

        Optional<Message<Object>> reply = events.stream()
                .filter(x -> x.size() > 0)
                .filter(x -> x.get(0) instanceof Message)
                .peek(list -> assertEquals("Should be one reply", 1, list.size()))
                .map(list -> list.get(0))
                .map(item -> (Message<Object>) item)
                .findAny();

        assertTrue("Must have reply", reply.isPresent());
        assertTrue("Must be of correct reply type", reply.get().body() instanceof String);

        MultiMap replyHeaders = reply.get().headers();
        String replyBodyStr = (String) reply.get().body();

        assertEquals("Payload must match expected", "", replyBodyStr);

        var optHeaders = Optional.ofNullable(replyHeaders.get("headerJson"));

        assertTrue("Must have valid headers", optHeaders.isPresent());

        var tryResponseHdrs = Try.of(() -> Json.decodeValue(optHeaders.get(), HeadersInternalResponseHeaderV2.class));
        assertTrue("Decode headers must succeed", tryResponseHdrs.isSuccess());
        assertEquals("Response topic must match expected", "foo:bar-response:v1", tryResponseHdrs.get().getEventName());
        assertTrue("Response must be error", tryResponseHdrs.get().getIsErr());
        assertEquals("Exception Name must match", BadRequestException.class.getSimpleName(),
                tryResponseHdrs.get().getExceptionName());
        Assert.assertTrue(tryResponseHdrs.get().getErrMsg().contains("DEMO"));
        processor.unregister().test().awaitCount(1000).assertNoErrors().assertComplete();
    }

    @Test
    public void testHandlerFullPipeServiceUnavailable() throws InterruptedException {
        PowerMockito.when(ApplicationHealthCheck.isHealthy(anyInt())).thenReturn(false);
        Vertx vertx = Vertx.vertx();
        WorldviewClientsCache.getInstance().init(vertx);
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(createEventHandlerData(goodHandler))
                .withThreadPool(threadPool)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withPolicyLoader(mock(TLPolicyLoader.class))
                .withOpaClient(opaClient)
                .build()
                .blockingGet();

        processor.register();

        // Create dummy header
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();

        String eventId = UUID.randomUUID().toString();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withAppName("foo")
                .withTimestamp(new Date().getTime());

        header.withEventName("foo:bar:v1")
//                .withEventVersion("1.0")
                .withLicensePlate("XXYY")
                .withDataspace("default")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        HelloRequest request = new HelloRequest("TEST FULL");
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap.getDelegate());

        processor.unregister().test().awaitCount(1000).assertNoErrors().assertComplete();

        assertNotNull("Processor must have been created.", processor);

        SchemasRepo.getInstance(vertx, contextLogger).getSchemasFromResource(TLEventProcessorTest.class)
                .test()
                .assertNoErrors()
                .await(5, TimeUnit.SECONDS);

        vertx.eventBus()
                .rxRequest(processor.getPrefix() + header.getEventName(), Json.encode(request), options)
                .test()
                .assertNotComplete();

        processor.register();

        TestObserver<Message<Object>> observer = vertx.eventBus()
                .rxRequest(processor.getPrefix() + header.getEventName(), Json.encode(request), options)
                .test();

        List<List<Object>> events = observer.awaitDone(5, TimeUnit.SECONDS)
                .assertComplete()
                .assertNoErrors()
                .assertNoTimeout()
                .assertValueCount(1)
                .getEvents();

        Optional<Message<Object>> reply = events.stream()
                .filter(x -> x.size() > 0)
                .filter(x -> x.get(0) instanceof Message)
                .peek(list -> assertEquals("Should be one reply", 1, list.size()))
                .map(list -> list.get(0))
                .map(item -> (Message<Object>) item)
                .findAny();

        assertTrue("Must have reply", reply.isPresent());
        assertTrue("Must be of correct reply type", reply.get().body() instanceof String);

        MultiMap replyHeaders = reply.get().headers();
        String replyBodyStr = (String) reply.get().body();

        assertEquals("Payload must match expected", "", replyBodyStr);

        var optHeaders = Optional.ofNullable(replyHeaders.get("headerJson"));

        assertTrue("Must have valid headers", optHeaders.isPresent());

        var tryResponseHdrs = Try.of(() -> Json.decodeValue(optHeaders.get(), HeadersInternalResponseHeaderV2.class));
        assertTrue("Decode headers must succeed", tryResponseHdrs.isSuccess());
        assertEquals("Response topic must match expected", "foo:bar-response:v1", tryResponseHdrs.get().getEventName());
        assertTrue("Response must be error", tryResponseHdrs.get().getIsErr());
        assertEquals("Exception Name must match", ServiceTemporaryUnavailableException.class.getSimpleName(),
                tryResponseHdrs.get().getExceptionName());
        Assert.assertTrue(tryResponseHdrs.get().getErrMsg().contains("unavailable"));

        processor.unregister().test().awaitCount(1000).assertNoErrors().assertComplete();
    }

    private EventHandlerData<HelloRequest, HelloResponse> createEventHandlerData(
            TLEventHandler<HelloRequest, HelloResponse> handler) {
        return createEventHandlerData(handler, null);
    }

    private EventHandlerData<HelloRequest, HelloResponse> createEventHandlerData(
            TLEventHandlerReactive<HelloRequest, HelloResponse> handlerReactive) {
        return createEventHandlerData(null, handlerReactive);
    }

    private EventHandlerData<HelloRequest, HelloResponse> createEventHandlerData(
            TLEventHandler<HelloRequest, HelloResponse> handler,
            TLEventHandlerReactive<HelloRequest, HelloResponse> handlerReactive) {

        ModuleContext moduleContext = mock(ModuleContext.class);
        when(moduleContext.getPrefix()).thenReturn("");

        return Try.of(() -> {
            var builder = EventHandlerData.builder(Vertx.vertx(), contextLogger)
                    .withInputEvent(HelloRequest.class.getName())
                    .withOutputEvent(HelloResponse.class.getName())
                    .withModuleContext(moduleContext);
            if (Objects.nonNull(handler)) {
                builder.withSyncInstance(handler);
            }
            if (Objects.nonNull(handlerReactive)) {
                builder.withReactiveInstance(handlerReactive);
            }
            return builder.build();
        })
                .onFailure(Throwable::printStackTrace)
                .orElse((EventHandlerData) null);
    }

    public static class TLEventHandlerBad extends TLEventHandler<HelloRequest, HelloResponse> {

        @Override
        public HelloResponse processEvent(Context context, HelloRequest tlObject) throws HttpCodedException {
            return null;
        }
    }

    @TLHandler(
            input = "foo:bar:v1",
            output = "foo:bar-response:v1"
    )
    public static class TLEventHandlerGood extends TLEventHandler<HelloRequest, HelloResponse> {

        @Override
        public HelloResponse processEvent(Context context, HelloRequest event) throws HttpCodedException {
            HelloResponse helloResponse = new HelloResponse();
            helloResponse.setMessage("Hello:" + event.getMessage());
            return helloResponse;
        }
    }

    @TLHandler(
            input = "foo:bar:v1",
            output = "foo:bar-response:v1"
    )
    public static class TLEventHandlerGoodRx extends TLEventHandlerReactive<HelloRequest, HelloResponse> {

        @Override
        public Single<HelloResponse> processEvent(Context context, HelloRequest event) {
            HelloResponse helloResponse = new HelloResponse();
            helloResponse.setMessage("Hello:" + event.getMessage());
            return Single.just(helloResponse);
        }
    }

    @TLHandler(
            input = "foo:bar:v1",
            output = "foo:bar-response:v1"
    )
    public static class TLEventHandlerAlwaysThrow extends TLEventHandler<HelloRequest, HelloResponse> {

        public static final String ERROR_MSG = "DEMO";

        @Override
        public HelloResponse processEvent(Context context, HelloRequest event) throws HttpCodedException {
            throw new HttpCodedException(HandlerErrorCode._404_NOT_FOUND, ERROR_MSG);
        }
    }

    @TLHandler(
            input = "foo:bar:v1",
            output = "foo:bar-response:v1"
    )
    public static class TLEventHandlerRxAlwaysThrow extends TLEventHandlerReactive<HelloRequest, HelloResponse> {

        @Override
        public Single<HelloResponse> processEvent(Context context, HelloRequest event) {
            return Single.error(new HttpCodedException(HandlerErrorCode._400_BAD_REQUEST, "DEMO"));
//            throw new HttpCodedException(HandlerErrorCode._400_BAD_REQUEST, "DEMO");
        }
    }
}
