package com.tracelink.dnp.sdk.handlers.events;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ResourceCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.exceptions.HandlerException;
import com.tracelink.dnp.sdk.handlers.events.ProcessorTestHelper.TLEventHandlerBad;
import com.tracelink.dnp.sdk.handlers.events.ProcessorTestHelper.TLEventHandlerGood;
import com.tracelink.dnp.sdk.handlers.events.ProcessorTestHelper.TLEventHandlerProcessFail;
import com.tracelink.dnp.sdk.handlers.events.common.DnpBaseEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpIntermediateRequest;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.reactivex.observers.TestObserver;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import io.vertx.reactivex.core.eventbus.MessageConsumer;
import org.apache.commons.lang3.tuple.Pair;
import org.hamcrest.junit.MatcherAssert;
import org.junit.After;
import org.junit.AfterClass;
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
import org.reactivestreams.Subscriber;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.database.worldview.util.TLDBTestUtils.mockTLDBClientRxInit;
import static com.tracelink.dnp.sdk.handlers.events.ProcessorTestHelper.buildProcessor;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@SuppressWarnings({"rawtypes", "unchecked"})
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({TLDBDelegator.class, AwsHub.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class DnpEventProcessorTest extends ProcessorTestBase {

    @Mock
    private Counter handleEventSuccess;

    @Mock
    private Counter handleEventFailed;

    @Mock
    private Timer handleEventTimer;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DnpEventProcessorTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DnpEventProcessorTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        AwsHub mockAwsHub = Mockito.mock(AwsHub.class);
        PowerMockito.mockStatic(AwsHub.class);
        PowerMockito.when(AwsHub.getInstance(any(),any(),any())).thenReturn(mockAwsHub);

        Whitebox.setInternalState(MPFConfigRetriever.getInstance(), "initialized", true);
        Whitebox.setInternalState(ProducerRegistry.getInstance(), "initialized", true);
        mockTLDBClientRxInit();
    }

    @After
    public void afterEach() {
        super.afterEach();

        TLCircuitBreaker tlCircuitBreaker = ResourceCircuitBreakerRegistry.getInstance().getCircuitBreaker(TLDBClient.class);
        CircuitBreaker circuitBreaker = Try.of(() -> Whitebox.getInternalState(tlCircuitBreaker, CircuitBreaker.class))
                .orElseThrow(RuntimeException::new);
        circuitBreaker.transitionToClosedState();
    }

    @Test
    public void testRegister() {
        MessageConsumer consumer = PowerMockito.mock(MessageConsumer.class);
        PowerMockito.when(consumer.toFlowable()).thenReturn(new Flowable() {
            @Override
            protected void subscribeActual(Subscriber s) {

            }
        });
        PowerMockito.when(eventBus.localConsumer(anyString())).thenReturn(consumer);
        PowerMockito.when(consumer.pause()).thenReturn(null);
        PowerMockito.when(consumer.resume()).thenReturn(null);

        TLEventHandlerGood handler = new TLEventHandlerGood();
        DnpEventProcessor processor = buildProcessor(handler);
        assertThat(processor, is(not(nullValue())));

        DnpContext context = PowerMockito.mock(DnpContext.class);
        processor.localRegister(context).test().assertNoErrors();
        assertThat(handler.isDidRegister(), is(true));
    }

    @Test
    public void testUnregister() {
        TLEventHandlerGood handler = new TLEventHandlerGood();
        DnpEventProcessor processor = buildProcessor(handler);
        assertThat(processor, is(not(nullValue())));

        Disposable consumerDisposable = PowerMockito.mock(Disposable.class);
        Whitebox.setInternalState(processor, consumerDisposable, DnpBaseEventProcessor.class);

        MessageConsumer messageConsumer = PowerMockito.mock(MessageConsumer.class);
        PowerMockito.when(messageConsumer.rxUnregister()).thenReturn(Completable.complete());
        Whitebox.setInternalState(processor, messageConsumer, DnpBaseEventProcessor.class);

        DnpContext context = PowerMockito.mock(DnpContext.class);
        processor.unregister(context).test().assertNoErrors();
        assertThat(handler.isDidDestroy(), is(true));
    }

    @Test
    public void testBuildContext() {
        TLEventHandlerGood handler = new TLEventHandlerGood();
        DnpEventProcessor processor = buildProcessor(handler);
        assertThat(processor, is(not(nullValue())));

        String eventName = "foo:bar:v1";
        HeadersInternalRequestHeaderV2 header = buildHeader(eventName, true);

        // Test private method
        Try<Maybe<TLContext>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "buildContext",
                        header, contextLogger));

        assertThat(whiteBoxResult.isSuccess(), is(true));

        Maybe<TLContext> context = whiteBoxResult.get();

        context
                .doOnSuccess(ctx -> {
                    assertThat(ctx, is(not(nullValue())));
                    assertThat(ctx, is(instanceOf(DnpContext.class)));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertComplete();
    }

    @Test(timeout = TIMEOUT)
    public void testInvokeHandlerSuccess() {
        String eventName = "foo:bar:v1";
        String configJson = ConfigUtilsForTest.getConfigJsonWithBusinessContext(eventName);
        JsonObject configObj = JsonObject.fromJson(configJson).orElseThrow(RuntimeException::new);

        DnpEventProcessor processor = buildProcessor(new TLEventHandlerGood(), configObj);
        assertThat(processor, is(not(nullValue())));


        HeadersInternalRequestHeaderV2 header = buildHeader(eventName, true);

        DnpContext context = DnpContextBuilder.forProcessor(processor)
                .withHeader(header)
                .withConfig(configObj)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler)
                .withPrefixLookupManager(PowerMockito.mock(PrefixLookupManagerVertex.class))
                .withPolicyVerifier(PowerMockito.mock(PolicyVerifier.class))
                .withVaultKeyLoader(TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER)
                .buildNonRx()
                .map(DnpContext.class::cast)
                .blockingGet();

        String eventBody = "DEMO PAYLOAD";
        Message<String> event = buildMockEvent(eventName, eventBody);

        DnpIntermediateRequest<String> request = Try.of(() -> Json.encode(new HelloRequest(eventBody)))
                .map(payload -> DnpIntermediateRequest.<String>builder()
                        .withEvent(event)
                        .withHandlerContext(context)
                        .withHeaders(header)
                        .withPayload(payload)
                        .build()
                ).orElseThrow(RuntimeException::new);

        String replyTopic = "foo:bar-response:v1";
        // Test private method
        Try<Single<DnpIntermediateRequest<HelloResponse>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "invokeHandler",
                        request, header.getEventName(), replyTopic));

        assertThat(whiteBoxResult.isSuccess(), is(true));
        var result = whiteBoxResult.get();
        assertThat(result, is(not(nullValue())));

        // Check response
        DnpIntermediateRequest<HelloResponse> helloResponse = result.blockingGet();
        MatcherAssert.assertThat(helloResponse, is(not(nullValue())));
        MatcherAssert.assertThat(helloResponse.payload(), is(not(nullValue())));
        MatcherAssert.assertThat(helloResponse.payload().getMessage(), is("Hello:" + eventBody));

        // Check for both info level logs
        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> strCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> objCaptor = ArgumentCaptor.forClass(String.class);
        // 'Before' log
        Mockito.verify(contextLogger, Mockito.times(2)).info(msgCaptor.capture(), strCaptor.capture(),
                objCaptor.capture());
        MatcherAssert.assertThat(msgCaptor.getAllValues().get(0), containsString("handleEvent enter"));
        MatcherAssert.assertThat(strCaptor.getAllValues().get(0), is(header.getEventName()));
        MatcherAssert.assertThat(objCaptor.getAllValues().get(0), is(true));
        // 'After' log
        MatcherAssert.assertThat(msgCaptor.getAllValues().get(1), containsString("handleEvent exit"));
        MatcherAssert.assertThat(msgCaptor.getAllValues().get(1), containsString("success"));
        MatcherAssert.assertThat(strCaptor.getAllValues().get(1), is(eventName));
        // Business context for HelloRequest (configured at top of test method)
        ArgumentCaptor<Map> mapArgCaptor = ArgumentCaptor.forClass(Map.class);
        Mockito.verify(contextLogger, Mockito.times(1))
                .addBusinessContext(mapArgCaptor.capture());
        Map expectedParamMapValue = mapArgCaptor.getValue();
        assertEquals(1, expectedParamMapValue.size());
        assertEquals("DEMO PAYLOAD", expectedParamMapValue.get("msg"));
    }

    @Test(timeout = TIMEOUT)
    public void testCreateSuccessMessage() {
        String eventName = "foo:bar:v1";
        String configJson = ConfigUtilsForTest.getConfigJsonWithBusinessContext(eventName);
        JsonObject configObj = JsonObject.fromJson(configJson).orElseThrow(RuntimeException::new);

        DnpEventProcessor processor = buildProcessor(new TLEventHandlerGood(), configObj);
        assertThat(processor, is(not(nullValue())));

        HeadersInternalRequestHeaderV2 header = buildHeader(eventName, true);
        header.withProcessNetworkId("processNetworkId1")
                .withContextualOwner("lastAppOwner");

        DnpContext context = DnpContextBuilder.forProcessor(processor)
                .withHeader(header)
                .withConfig(configObj)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler)
                .withPrefixLookupManager(PowerMockito.mock(PrefixLookupManagerVertex.class))
                .withPolicyVerifier(PowerMockito.mock(PolicyVerifier.class))
                .withVaultKeyLoader(TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER)
                .buildNonRx()
                .map(DnpContext.class::cast)
                .blockingGet();

        MatcherAssert.assertThat(context.headers().event().processNetworkId(), is(header.getProcessNetworkId()));
        MatcherAssert.assertThat(context.headers().event().contextualOwner(), is(header.getContextualOwner()));

        String eventBody = "DEMO PAYLOAD";
        Message<String> event = buildMockEvent(eventName, eventBody);

        DnpIntermediateRequest<String> request = Try.of(() -> Json.encode(new HelloRequest(eventBody)))
                .map(payload -> DnpIntermediateRequest.<String>builder()
                        .withEvent(event)
                        .withHandlerContext(context)
                        .withHeaders(header)
                        .withPayload(payload)
                        .build()
                ).orElseThrow(RuntimeException::new);

        // Test private method
        Try<Pair<DeliveryOptions, String>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "createSuccessMessage",
                        request, header.getEventName()));

        assertThat(whiteBoxResult.isSuccess(), is(true));
        var result = whiteBoxResult.get();
        assertThat(result, is(not(nullValue())));

        HeadersInternalResponseHeaderV2 responseHeaderV1 = Json.decodeValue(
                result.getLeft().getHeaders().get("headerJson"), HeadersInternalResponseHeaderV2.class);
        MatcherAssert.assertThat(responseHeaderV1.getProcessNetworkId(), is(header.getProcessNetworkId()));
        MatcherAssert.assertThat(responseHeaderV1.getContextualOwner(), is(header.getContextualOwner()));
    }

    @Test(timeout = TIMEOUT, expected = RuntimeException.class)
    public void testInvokeHandlerReturnFailure() {
        DnpEventProcessor processor = buildProcessor(new TLEventHandlerProcessFail());
        assertThat(processor, is(not(nullValue())));

        String eventName = "foo:bar:v1";
        HeadersInternalRequestHeaderV2 header = buildHeader(eventName, true);

        DnpContext context = DnpContextBuilder.forProcessor(processor)
                .withHeader(header)
                .withConfig(defaultConfig)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler)
                .withPrefixLookupManager(PowerMockito.mock(PrefixLookupManagerVertex.class))
                .withPolicyVerifier(PowerMockito.mock(PolicyVerifier.class))
                .withVaultKeyLoader(TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER)
                .buildNonRx()
                .map(DnpContext.class::cast)
                .blockingGet();

        String eventBody = "DEMO PAYLOAD";
        Message<String> event = buildMockEvent(eventName, eventBody);

        DnpIntermediateRequest<String> request = Try.of(() -> Json.encode(new HelloRequest(eventBody)))
                .map(payload -> DnpIntermediateRequest.<String>builder()
                        .withEvent(event)
                        .withHandlerContext(context)
                        .withHeaders(header)
                        .withPayload(payload)
                        .build()
                ).orElseThrow(RuntimeException::new);

        String replyTopic = "foo:bar-response:v1";
        // Test private method
        Try<Single<DnpIntermediateRequest<HelloResponse>>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "invokeHandler",
                        request, header.getEventName(), replyTopic));

        assertThat(whiteBoxResult.isSuccess(), is(true));
        var result = whiteBoxResult.get();
        assertThat(result, is(not(nullValue())));

        //noinspection ResultOfMethodCallIgnored
        result.doOnError(ex -> {
            assertThat(ex, is(instanceOf(HandlerException.class)));
            HandlerException handlerException = (HandlerException) ex;
            assertThat(handlerException.getExceptionName(), is(BadRequestException.class.getSimpleName()));
        }).blockingGet();
    }

    @Test(timeout = TIMEOUT)
    public void testGetAnnotationInformationSuccess() {
        DnpEventProcessor processor = buildProcessor(new TLEventHandlerGood());
        assertThat(processor, is(not(nullValue())));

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
    public void testGetAnnotationInformationFailure() {
        DnpEventProcessor processor = buildProcessor(new TLEventHandlerBad());
        assertThat(processor, is(not(nullValue())));

        // Test private method
        Try<Try<TLHandler>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "getAnnotationInformation"));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());

        Try<TLHandler> result = whiteBoxResult.get();
        assertTrue("Annotation processing should have failed", result.isFailure());
        assertTrue("Should through an IllegalArgumentException",
                result.getCause() instanceof IllegalArgumentException);
        assertTrue("Should contain 'no annotation' error message.",
                result.getCause().getMessage().toLowerCase().contains("no annotation"));
    }

    @Test
    public void testHandlerFullPipeSuccess() throws InterruptedException {
        String payloadText = "TEST FULL";
        Message<Object> reply = runFullPipelineTest(payloadText, new TLEventHandlerGood(), true, true);

        MultiMap replyHeaders = reply.headers();
        var optHeaders = Optional.ofNullable(replyHeaders.get("headerJson"));
        assertThat(optHeaders.isPresent(), is(true));

        JsonObject headers = JsonObject.fromJson(optHeaders.get()).get();
        assertThat(headers.getBoolean("isErr"), is(false));

        assertThat(reply.body(), is(instanceOf(String.class)));
        Map<String, Object> messageData =
                com.tracelink.dnp.utils.parser.Json.decodeValue((String) reply.body(), TypeReferences.MAP_STRING_OBJECT)
                        .orElse(Maps.newHashMap());
        assertThat(messageData.isEmpty(), is(false));
        assertThat(messageData.containsKey("message"), is(true));
        assertThat(messageData.get("message").toString(), containsString(payloadText));
    }

    @Test
    public void testHandlerErrorFullPipe() throws InterruptedException {
        String payloadText = "TEST FULL";
        Message<Object> reply = runFullPipelineTest(payloadText, new TLEventHandlerProcessFail(), false, true);

        MultiMap replyHeaders = reply.headers();
        var optHeaders = Optional.ofNullable(replyHeaders.get("headerJson"));
        assertThat(optHeaders.isPresent(), is(true));

        var headerTry = Try.of(() -> Json.decodeValue(optHeaders.get(), HeadersInternalResponseHeaderV2.class));
        assertThat(headerTry.isSuccess(), is(true));

        HeadersInternalResponseHeaderV2 header = headerTry.get();
        assertThat(header.getEventName(), is("foo:bar-response:v1"));
        assertThat(header.getIsErr(), is(true));
        assertThat(header.getExceptionName(), is(BadRequestException.class.getSimpleName()));
        assertThat(header.getErrMsg(), containsString("DEMO"));
    }

    @Test
    public void testHandlerServiceUnavailableErrorFullPipe() throws InterruptedException {
        // Force a circuit breaker event
        TLCircuitBreaker tlCircuitBreaker = ResourceCircuitBreakerRegistry.getInstance().getCircuitBreaker(TLDBClient.class);
        CircuitBreaker circuitBreaker = Try.of(() -> Whitebox.getInternalState(tlCircuitBreaker, CircuitBreaker.class))
                .orElseThrow(RuntimeException::new);
        circuitBreaker.transitionToForcedOpenState();

        String payloadText = "TEST FULL";
        Message<Object> reply = runFullPipelineTest(payloadText, new TLEventHandlerProcessFail(), false, false);

        MultiMap replyHeaders = reply.headers();
        var optHeaders = Optional.ofNullable(replyHeaders.get("headerJson"));
        assertThat(optHeaders.isPresent(), is(true));

        var headerTry = Try.of(() -> Json.decodeValue(optHeaders.get(), HeadersInternalResponseHeaderV2.class));
        assertThat(headerTry.isSuccess(), is(true));

        HeadersInternalResponseHeaderV2 header = headerTry.get();
        assertThat(header.getEventName(), is("foo:bar-response:v1"));
        assertThat(header.getIsErr(), is(true));
        assertThat(header.getExceptionName(), is(ServiceTemporaryUnavailableException.class.getSimpleName()));
        assertThat(header.getErrMsg(), containsString("unavailable"));
    }

    private Message<Object> runFullPipelineTest(String payload,
                                                DnpEventHandler<HelloRequest, HelloResponse> handler,
                                                boolean isSuccess,
                                                boolean verifyMetrics) throws InterruptedException {

        DefaultMetricRegistry registry = DefaultMetricRegistry.instance(moduleContext);
        String handlerClass = handler.getClass().getName();
        handleEventSuccess = MetricTestUtils.setupCounter(registry, handlerClass, "handleEvent.success");
        handleEventFailed = MetricTestUtils.setupCounter(registry, handlerClass, "handleEvent.failed");
        handleEventTimer = MetricTestUtils.setupTimer(registry, handlerClass, "handleEvent");

        Vertx vertx = Vertx.vertx();

        DnpEventProcessor processor = buildProcessor(handler, vertx);
        assertThat(processor, is(not(nullValue())));

        String eventName = "foo:bar:v1";
        HeadersInternalRequestHeaderV2 header = buildHeader(eventName, true);

        DnpContext context = DnpContextBuilder.forProcessor(processor)
                .withHeader(header)
                .withConfig(defaultConfig)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withVertx(vertx)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler)
                .withPrefixLookupManager(PowerMockito.mock(PrefixLookupManagerVertex.class))
                .withPolicyVerifier(PowerMockito.mock(PolicyVerifier.class))
                .withVaultKeyLoader(TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER)
                .buildNonRx()
                .map(DnpContext.class::cast)
                .blockingGet();

        processor.register(context).blockingAwait();

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        HelloRequest request = new HelloRequest(payload);
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap.getDelegate());

        SchemasRepo.getInstance(vertx, contextLogger).getSchemasFromResource(getClass())
                .flatMapCompletable(m -> SchemasRepo.getInstance(vertx, contextLogger).putSchemasForApp("foo", m))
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
                .peek(list -> assertThat(list.size(), is(1)))
                .map(list -> list.get(0))
                .map(item -> (Message<Object>) item)
                .findAny();

        TestUtils.sleep(25);

        // Verify metrics count
        if (verifyMetrics) {
            int successTimes = isSuccess ? 1 : 0;
            int failureTimes = isSuccess ? 0 : 1;
            assertThat(handleEventSuccess.count(), is((double) successTimes));
            assertThat(handleEventFailed.count(), is((double) failureTimes));
            assertThat(handleEventTimer.count(), is(1L));
        }

        assertThat(reply.isPresent(), is(true));
        return reply.get();
    }
}
