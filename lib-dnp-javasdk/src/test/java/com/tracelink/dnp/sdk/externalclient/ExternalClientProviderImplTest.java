package com.tracelink.dnp.sdk.externalclient;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.externalclient.ExternalClient;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupProvider;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.TLApplicationVerticle;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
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
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Assert;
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
import org.powermock.reflect.Whitebox;

import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.sdk.utils.TestUtils.setupThreading;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@SuppressWarnings("unchecked")
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({PrefixLookupRegistry.class, Schedulers.class})
public class ExternalClientProviderImplTest {

    private static final String REQ_MSG = "DEMO";
    private static final String RESP_MSG = "DEMO:RESP";

    @Mock
    private Vertx vertx;

    @Mock
    private EventBus eventBus;

    @Mock
    private PrefixLookupManager prefixLookupManager;

    @Mock
    private DnpContextRxImpl startupContext;

    private ModuleContext moduleContext;

    private ModuleContext buildModuleContext() {
        return ModuleContext.builder()
                .withApplicationId(uuid())
                .withAppName("test")
                .build();
    }

    private ContextLogger buildStartupLogger(ModuleContext moduleContext) {
        return Utils.createStartUpLogger(TLApplicationVerticle.class, "startup", moduleContext);
    }

    private HeadersInternalRequestHeaderV2 buildStartupHeader(ModuleContext moduleContext, ContextLogger startupLogger) {
        var headerContext = new HeaderContextV2()
                .withAppName(moduleContext.getApplicationName())
                .withOwnerId(GlobalConstants.PROMETHEUS_OWNER_ID)
                .withAuthzToken("");
        return new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withLicensePlate(startupLogger.getLicensePlate())
                .withContextualOwner(GlobalConstants.PROMETHEUS_OWNER_ID)
                .withStack(CallStackUtils.buildCallStackStartup(moduleContext, startupLogger))
                .withDataspace(GlobalConstants.STARTUP_DATASPACE);
    }

    private HeaderContextV2 createHeaderContext() {
        return new HeaderContextV2()
                .withAuthzToken("Authz")
                .withOwnerId(GlobalConstants.PROMETHEUS_OWNER_ID)
                .withAppName("foo");
    }

    private HeadersInternalRequestHeaderV2 createRequestHeader(String eventName) {
        return new HeadersInternalRequestHeaderV2()
                .withContextualOwner("contextOwner")
                .withContext(createHeaderContext())
                .withDataspace("default")
                .withEventName(eventName)
                .withLicensePlate("XXYY")
                .withStack(Map.of("0", String.join("|", "env", "foo", "module-foo", eventName)));
    }
    private HeadersInternalRequestHeaderV2 createRequestHeaderTwoStackEntries(String eventName) {
        return new HeadersInternalRequestHeaderV2()
                .withContextualOwner("contextOwner")
                .withContext(createHeaderContext())
                .withDataspace("default")
                .withEventName(eventName)
                .withLicensePlate("XXYY")
                .withStack(Map.of(
                        "0", String.join("|", "env", "foo", "module-foo", "startup"),
                        "1", String.join("|", "env", "foo", "module-foo", eventName)));
    }
    private HeadersInternalRequestHeaderV2 createRequestHeaderNoContext(String eventName) {
        return new HeadersInternalRequestHeaderV2()
                .withContextualOwner("contextOwner")
                .withDataspace("default")
                .withEventName(eventName)
                .withLicensePlate("XXYY")
                .withStack(Map.of("0", String.join("|", "env", "foo", "module-foo", eventName)));
    }

    private HeadersInternalResponseHeaderV2 createResponseHeader(String eventName) {
        return new HeadersInternalResponseHeaderV2()
                .withContext(createHeaderContext())
                .withDataspace("default")
                .withEventName(eventName)
                .withLicensePlate("XXYY");
    }

    @SuppressWarnings("unchecked")
    private void mockEventBusForResponseSuccess(HeadersInternalResponseHeaderV2 header) {
        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        Message<Object> response = mock(Message.class);
        PowerMockito.when(response.headers()).thenReturn(headerMap);
        PowerMockito.when(response.body()).thenReturn(Json.encode(new HelloResponse(RESP_MSG)));

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.just(response));
    }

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

        VertxUtils.getInstance().init(vertx);

        prefixLookupManager = PowerMockito.mock(PrefixLookupManager.class);
        when(prefixLookupManager.resolveTlRegionPrefixViaRedis(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Route for different region not found.")));
        when(prefixLookupManager.resolvePrefix(any(), any()))
                .thenAnswer(inv -> {
                    HeadersInternalRequestHeaderV2 hdr = inv.getArgument(0);
                    String appName = hdr.getContext().getAppName();
                    return Single.just(Pair.of(hdr, appName + ":"));
                });

        PrefixLookupProvider prefixLookupProvider = PowerMockito.mock(PrefixLookupProvider.class);
        when(prefixLookupProvider.getManager(any(ContextLogger.class), any())).thenReturn(Single.just(prefixLookupManager));

        PowerMockito.mockStatic(PrefixLookupRegistry.class);
        when(PrefixLookupRegistry.getProvider()).thenReturn(prefixLookupProvider);

        moduleContext = ModuleContext.builder().withApplicationId(uuid()).withAppName("test").build();
        ModuleCollection.addItems(moduleContext, new MetricRegistry(moduleContext));
        ContextLogger startupLogger = buildStartupLogger(moduleContext);
        HeadersInternalRequestHeaderV2 startupRequestHeader = buildStartupHeader(moduleContext, startupLogger);
        Headers startupHeaders = new HeadersImpl(moduleContext, startupRequestHeader, null, (MPFContext) null,
                startupLogger);

        startupContext = PowerMockito.mock(DnpContextRxImpl.class);
        PowerMockito.when(startupContext.getModuleContext()).thenReturn(moduleContext);
        PowerMockito.when(startupContext.log()).thenReturn(startupLogger);
        PowerMockito.when(startupContext.headers()).thenReturn(startupHeaders);
        setupThreading();
    }

    @After
    public void afterEach() {
        ModuleCollection.removeAll(moduleContext);
    }

    @Test
    public void testGetClient() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeaderNoContext(eventName);
        ExternalClient client = new ExternalClientProviderImpl().getClient(startupContext, header).blockingGet();
        assertThat(client, is(notNullValue()));
    }

    @Test
    public void testProviderStartupHeader() {
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        header.withContext(new HeaderContextV2());
        ExternalClient client = new ExternalClientProviderImpl().getClient(startupContext, header).blockingGet();

        ContextLogger logger = Whitebox.getInternalState(client, ContextLogger.class);
        Assert.assertEquals("startup", logger.getLicensePlate());

        HeadersInternalRequestHeaderV2 requestHeader = Whitebox.getInternalState(client, HeadersInternalRequestHeaderV2.class);
        Assert.assertEquals("startup", requestHeader.getLicensePlate());
        Assert.assertTrue(requestHeader.getStack().get("0").toString().contains("onStart:v1"));
        Assert.assertEquals(GlobalConstants.PROMETHEUS_OWNER_ID, requestHeader.getContextualOwner());
        Assert.assertEquals("test", requestHeader.getContext().getAppName());

        Assert.assertEquals("", CallStackUtils.getCallingAppName(requestHeader));
        Map<String, String> contextParams = Whitebox.getInternalState(logger, "contextParams");
        // On Startup uses moduleContext.getAppName() to populate callingAppName. This is an edge case
        Assert.assertEquals("test", contextParams.get("callingAppName"));
    }

    @Test
    public void testProviderCustomHeader() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        ExternalClient client = new ExternalClientProviderImpl().getClient(startupContext, header).blockingGet();

        ContextLogger logger = Whitebox.getInternalState(client, ContextLogger.class);
        Assert.assertEquals("XXYY", logger.getLicensePlate());

        HeadersInternalRequestHeaderV2 requestHeader = Whitebox.getInternalState(client, HeadersInternalRequestHeaderV2.class);
        Assert.assertEquals("XXYY", requestHeader.getLicensePlate());
        Assert.assertEquals(String.join("|", "env", "foo", "module-foo", eventName)
                ,requestHeader.getStack().get("0"));
        Assert.assertEquals("contextOwner", requestHeader.getContextualOwner());
        Assert.assertEquals("foo", requestHeader.getContext().getAppName());

        Assert.assertEquals("", CallStackUtils.getCallingAppName(requestHeader));
        Map<String, String> contextParams = Whitebox.getInternalState(logger, "contextParams");
        Assert.assertEquals("", contextParams.get("callingAppName"));
    }
    @Test
    public void testProviderCustomHeaderTwoStackEntries() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeaderTwoStackEntries(eventName);
        ExternalClient client = new ExternalClientProviderImpl().getClient(startupContext, header).blockingGet();

        ContextLogger logger = Whitebox.getInternalState(client, ContextLogger.class);
        Assert.assertEquals("XXYY", logger.getLicensePlate());

        HeadersInternalRequestHeaderV2 requestHeader = Whitebox.getInternalState(client, HeadersInternalRequestHeaderV2.class);
        Assert.assertEquals("XXYY", requestHeader.getLicensePlate());
        Assert.assertEquals(String.join("|", "env", "foo", "module-foo", eventName)
                ,requestHeader.getStack().get("1"));
        Assert.assertEquals("contextOwner", requestHeader.getContextualOwner());
        Assert.assertEquals("foo", requestHeader.getContext().getAppName());

        Assert.assertEquals("foo", CallStackUtils.getCallingAppName(requestHeader));
        Map<String, String> contextParams = Whitebox.getInternalState(logger, "contextParams");
        Assert.assertEquals("foo", contextParams.get("callingAppName"));
    }

    @Test
    public void testSendObjectResponseHeader() {
        String eventName = "foo:foo-bar:v1";
        String appName = "foo";
        HeadersInternalRequestHeaderV2 requestHeader = createRequestHeader(eventName);
        HeadersInternalResponseHeaderV2 responseHeader = createResponseHeader(eventName).withIsErr(false);
        mockEventBusForResponseSuccess(responseHeader);

        Single<ExternalClient> externalClient = new ExternalClientProviderImpl().getClient(startupContext, requestHeader);

        HelloRequest request = new HelloRequest(REQ_MSG);
        List<Pair<HeadersInternalResponseHeaderV2, HelloResponse>> responses = externalClient.flatMap(client ->
                        client.send(eventName, appName, request, HelloResponse.class))
                .test()
                .assertNoErrors()
                .values();

        assertThat(responses, is(not(nullValue())));
        assertThat(responses.size(), is(1));

        HelloResponse response = responses.get(0).getRight();
        assertThat(response, is(not(nullValue())));
        assertThat(response.getMessage(), is(RESP_MSG));

        Assert.assertEquals(responseHeader, responses.get(0).getLeft());
    }

    @Test
    public void testSendStringResponseHeader() {
        String eventName = "foo:foo-bar:v1";
        String appName = "foo";
        HeadersInternalRequestHeaderV2 requestHeader = createRequestHeader(eventName);
        HeadersInternalResponseHeaderV2 responseHeader = createResponseHeader(eventName).withIsErr(false);
        mockEventBusForResponseSuccess(responseHeader);

        Single<ExternalClient> externalClient = new ExternalClientProviderImpl().getClient(startupContext, requestHeader);

        HelloRequest request = new HelloRequest(REQ_MSG);
        String requestStr = Json.encode(request);
        List<Pair<HeadersInternalResponseHeaderV2, String>> responses = externalClient.flatMap(client ->
                client.send(eventName, appName, requestStr))
                .test()
                .assertNoErrors()
                .values();

        assertThat(responses, is(not(nullValue())));
        assertThat(responses.size(), is(1));

        String responseStr = responses.get(0).getRight();
        assertThat(responseStr, is(not(emptyOrNullString())));

        HelloResponse response = Json.decodeValue(responseStr, HelloResponse.class);
        assertThat(response, is(not(nullValue())));
        assertThat(response.getMessage(), is(RESP_MSG));

        Assert.assertEquals(responseHeader, responses.get(0).getLeft());
    }
}
