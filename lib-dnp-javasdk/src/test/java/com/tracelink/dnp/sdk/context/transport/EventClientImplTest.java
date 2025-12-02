package com.tracelink.dnp.sdk.context.transport;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.json.Json;
import io.vertx.core.spi.tracing.VertxTracer;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import io.vertx.reactivex.core.eventbus.Message;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static com.tracelink.dnp.sdk.utils.TestUtils.setupThreading;
import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({Schedulers.class})
public class EventClientImplTest {

    private static final String REQ_MSG = "DEMO";
    private static final String RESP_MSG = "DEMO:RESP";
    private static final String ERR_MSG = "Expected error";
    private static final String EVENT_BUS_FAIL_MSG = "Event Bus failure";

    @Mock
    private Vertx vertx;

    @Mock
    private EventBus eventBus;

    @Mock
    private PrefixLookupManager prefixLookupManager;

    @Mock
    private ContextLogger logger;

    private ModuleContext moduleContext;

    @BeforeClass
    public static void beforeAll() {
        TestUtils.setupMicrometerMetrics();
    }

    @Before
    public void beforeEach() {
        eventBus = mock(EventBus.class);

        vertx = mock(Vertx.class);
        PowerMockito.when(vertx.eventBus()).thenReturn(eventBus);

        VertxTracer mockedTracer = mock(VertxTracer.class);
        VertxInternal vertxInternal = mock(VertxInternal.class);

        when(vertxInternal.tracer()).thenReturn(mockedTracer);
        when(vertx.getDelegate()).thenReturn(vertxInternal);

        logger = mock(ContextLogger.class);

        prefixLookupManager = PowerMockito.mock(PrefixLookupManager.class);
        when(prefixLookupManager.resolveTlRegionPrefixViaRedis(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Route for different region not found.")));
        when(prefixLookupManager.resolvePrefix(any(), any()))
                .thenAnswer(inv -> {
                    HeadersInternalRequestHeaderV2 hdr = inv.getArgument(0);
                    String appName = hdr.getContext().getAppName();
                    return Single.just(Pair.of(hdr, appName + ":"));
                });

        moduleContext = ModuleContext.builder().withApplicationId(uuid()).withAppName("test").build();
        ModuleCollection.addItems(moduleContext, new MetricRegistry(moduleContext));
        setupThreading();
    }

    @After
    public void afterEach() {
        ModuleCollection.removeAll(moduleContext);
    }

    @Test
    public void testSendObjectRecvObjectSuccess() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseSuccess(eventName);

        EventClient eventClient = createClient(header);

        HelloRequest request = new HelloRequest(REQ_MSG);
        Try<HelloResponse> responseTry = eventClient.send(eventName, request, HelloResponse.class);
        assertThat(responseTry, is(not(nullValue())));
        assertThat(responseTry.isSuccess(), is(true));

        HelloResponse response = responseTry.get();
        assertThat(response, is(not(nullValue())));
        assertThat(response.getMessage(), is(RESP_MSG));
    }

    @Test
    public void testSendObjectRecvObjectError() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseFailure(eventName);

        EventClient eventClient = createClient(header);

        HelloRequest request = new HelloRequest(REQ_MSG);
        Try<HelloResponse> responseTry = eventClient.send(eventName, request, HelloResponse.class);
        assertThat(responseTry, is(not(nullValue())));
        assertThat(responseTry.isSuccess(), is(false));

        Throwable cause = responseTry.getCause();
        assertThat(cause, is(instanceOf(BadRequestException.class)));
        assertThat(cause.getMessage(), is(ERR_MSG));
    }

    @Test
    public void testSendObjectPrefixError() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseSuccess(eventName);
        var prefixLookupManager = PowerMockito.mock(PrefixLookupManager.class);
        DnpContextBuilder ctxBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(vertx)
                .withModuleContext(ModuleContext.builder().build())
                .withVaultKeyLoader(TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER)
                .withLogger(logger)
                .withModuleContext(moduleContext)
                .withPrefixLookupManager(prefixLookupManager)
                .withHeader(header);
        EventClient eventClient = createClient(ctxBuilder);
        when(prefixLookupManager.resolveTlRegionPrefixViaRedis(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Route for different region not found.")));
        when(prefixLookupManager.resolvePrefix(header, logger))
                .thenReturn(Single.error(new NotFoundException("Route not found in local table")));
        when(prefixLookupManager.resolveOlympusPrefix(header, logger))
                .thenReturn(Single.error(new NotFoundException("Forwarding Route not found.")));
        HelloRequest request = new HelloRequest(REQ_MSG);
        assertThat(eventClient.send(eventName, request, HelloResponse.class).getCause(),
                is(instanceOf(NotFoundException.class)));
    }

    @Test
    public void testSendObjectRecvObjectFailure() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForFailure();

        EventClient eventClient = createClient(header);

        HelloRequest request = new HelloRequest(REQ_MSG);
        Try<HelloResponse> responseTry = eventClient.send(eventName, request, HelloResponse.class);
        assertThat(responseTry, is(not(nullValue())));
        assertThat(responseTry.isSuccess(), is(false));

        Throwable cause = responseTry.getCause();
        assertThat(cause, is(instanceOf(InternalServerErrorException.class)));
        assertThat(cause.getCause(), is(not(nullValue())));
        assertThat(cause.getCause().getMessage(), is(EVENT_BUS_FAIL_MSG));
    }

    @Test
    public void testSendStringRecvStringSuccess() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseSuccess(eventName);

        EventClient eventClient = createClient(header);

        HelloRequest request = new HelloRequest(REQ_MSG);
        String requestStr = Json.encode(request);
        Try<String> responseTry = eventClient.send(eventName, requestStr);
        assertThat(responseTry, is(not(nullValue())));
        assertThat(responseTry.isSuccess(), is(true));

        String responseStr = responseTry.get();
        assertThat(responseStr, is(not(emptyOrNullString())));

        HelloResponse response = Json.decodeValue(responseStr, HelloResponse.class);
        assertThat(response, is(not(nullValue())));
        assertThat(response.getMessage(), is(RESP_MSG));
    }

    @Test
    public void testSendStringRecvStringError() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseFailure(eventName);

        EventClient eventClient = createClient(header);

        HelloRequest request = new HelloRequest(REQ_MSG);
        String requestStr = Json.encode(request);
        Try<String> responseTry = eventClient.send(eventName, requestStr);
        assertThat(responseTry, is(not(nullValue())));
        assertThat(responseTry.isSuccess(), is(false));

        Throwable cause = responseTry.getCause();
        assertThat(cause, is(instanceOf(BadRequestException.class)));
        assertThat(cause.getMessage(), is(ERR_MSG));
    }

    @Test
    public void testSendStringRecvStringFailure() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForFailure();

        EventClient eventClient = createClient(header);

        HelloRequest request = new HelloRequest(REQ_MSG);
        String requestStr = Json.encode(request);
        Try<String> responseTry = eventClient.send(eventName, requestStr);
        assertThat(responseTry, is(not(nullValue())));
        assertThat(responseTry.isSuccess(), is(false));

        Throwable cause = responseTry.getCause();
        assertThat(cause, is(instanceOf(InternalServerErrorException.class)));
        assertThat(cause.getCause(), is(not(nullValue())));
        assertThat(cause.getCause().getMessage(), is(EVENT_BUS_FAIL_MSG));
    }

    @Test
    public void testCreateHeaderInfo() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseSuccess(eventName);

        EventClient eventClient = createClient(header);
        ((EventClientImpl) eventClient).createHeaderInfo(eventName, "foo", Maps.newHashMap())
                .test()
                .assertNoErrors()
                .assertValue(headerInfo -> StringUtils.equals(headerInfo.topic(), eventName))
                .assertValue(headerInfo -> StringUtils.equals(headerInfo.prefix(), "foo:"));
    }

    @Test
    public void testCreateHeaderInfoUsingAlteredPrefixKey() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseSuccess(eventName);

        EventClient eventClient = createClient(header);
        ((EventClientImpl) eventClient)
                .createHeaderInfoUsingAlteredPrefixKey("condition:from:to:type", "foo", eventName)
                .test()
                .assertNoErrors()
                .assertValue(headerInfo -> StringUtils.equals(headerInfo.topic(), eventName))
                .assertValue(headerInfo -> StringUtils.equals(headerInfo.prefix(), "foo:"));
    }

    private void mockEventBusForResponseSuccess(String eventName) {
        mockEventBusForSuccess(createResponseHeader(eventName).withIsErr(false));
    }

    private void mockEventBusForResponseFailure(String eventName) {
        mockEventBusForSuccess(createResponseHeader(eventName)
                .withIsErr(true).withErrMsg(ERR_MSG).withExceptionName(BadRequestException.class.getSimpleName()));
    }

    @SuppressWarnings("unchecked")
    private void mockEventBusForSuccess(HeadersInternalResponseHeaderV2 header) {
        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        Message<Object> response = mock(Message.class);
        PowerMockito.when(response.headers()).thenReturn(headerMap);
        PowerMockito.when(response.body()).thenReturn(Json.encode(new HelloResponse(RESP_MSG)));

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.just(response));
    }

    private void mockEventBusForFailure() {
        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.error(new Exception(EVENT_BUS_FAIL_MSG)));
    }

    private HeadersInternalRequestHeaderV2 createRequestHeader(String eventName) {
        return new HeadersInternalRequestHeaderV2()
                .withContextualOwner("contextOwner")
                .withContext(createHeaderContext())
                .withDataspace("default")
                .withEventName(eventName)
                .withLicensePlate("XXYY");
    }

    private HeadersInternalResponseHeaderV2 createResponseHeader(String eventName) {
        return new HeadersInternalResponseHeaderV2()
                .withContext(createHeaderContext())
                .withDataspace("default")
                .withEventName(eventName)
                .withLicensePlate("XXYY");
    }

    private HeaderContextV2 createHeaderContext() {
        return new HeaderContextV2()
                .withAuthzToken("Authz")
                .withEventId(uuid())
                .withOwnerId(uuid())
                .withPublisher(uuid())
                .withAppName("foo")
                .withTimestamp(utcNow());
    }

    private EventClient createClient(HeadersInternalRequestHeaderV2 header) {
        DnpContextBuilder ctxBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(vertx)
                .withModuleContext(ModuleContext.builder().build())
                .withVaultKeyLoader(TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER)
                .withLogger(logger)
                .withModuleContext(moduleContext)
                .withPrefixLookupManager(prefixLookupManager)
                .withHeader(header);
        return createClient(ctxBuilder);
    }

    public static EventClient createClient(DnpContextBuilder ctxBuilder) {
        return new EventClientImpl(ctxBuilder);
    }
}
