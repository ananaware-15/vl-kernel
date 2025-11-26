package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.common.conditionv1.WorkflowState;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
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

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.utils.TestUtils.setupThreading;
import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@SuppressWarnings("unchecked")
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({Schedulers.class})
public class EventClientRxImplTest {

    private static final String HDR_BUSINESS_OBJECT = "businessObject";
    private static final String HDR_CONTEXT_OWNER = "contextOwner";
    private static final String HDR_OPERATION_TYPE = "operationType";
    private static final String REQ_MSG = "DEMO";
    private static final String RESP_MSG = "DEMO:RESP";
    private static final String ERR_MSG = "Expected error";
    private static final String EVENT_BUS_FAIL_MSG = "Event Bus failure";
    private static final String INVALID_EVENT = "Invalid Event";
    private static final String CONDITION_HANDLER_EVENT = "common:condition:v1";
    private static final String TRANSITION_HANDLER_EVENT = "common:transition:v1";
    private final AtomicReference<String> requestHeaders = new AtomicReference<>();

    @Mock
    private Vertx vertx;

    @Mock
    private EventBus eventBus;

    @Mock
    private PrefixLookupManager prefixLookupManager;

    @Mock
    private ContextLogger logger;

    private JsonObject defaultConfig;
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

        VertxTracer<?, ?> mockedTracer = mock(VertxTracer.class);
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

        defaultConfig = new JsonObject();
        defaultConfig.put("initialOwner", "test");
        defaultConfig.put("initialInternalDataSpace", "test");
        defaultConfig.put("initialOutboundDataSpace", "test");

        moduleContext = ModuleContext.builder().withApplicationId(uuid()).withAppName("test").build();
        ModuleCollection.addItems(moduleContext, new MetricRegistry(moduleContext));
        setupThreading();

        requestHeaders.set(null);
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
        DnpContextBuilder builder = fill(header, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        EventClientRx eventClient = createClient(builder);

        HelloRequest request = new HelloRequest(REQ_MSG);
        List<HelloResponse> responses = eventClient.send(eventName, request, HelloResponse.class)
                .test()
                .assertNoErrors()
                .values();

        assertThat(responses, is(notNullValue()));
        assertThat(responses.size(), is(1));

        HelloResponse response = responses.get(0);
        assertThat(response, is(notNullValue()));
        assertThat(response.getMessage(), is(RESP_MSG));
    }

    @Test
    public void testSendEventDataClassOverride() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseSuccess(eventName);
        DnpContextBuilder builder = fill(header, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        EventClientRx eventClient = createClient(builder);

        String processNetworkId = "test";
        HelloRequest request = new HelloRequest(REQ_MSG);
        List<HelloResponse> responses =
                eventClient.send(eventName, request, HelloResponse.class,
                        new EventClientRx.HeadersOverride().withProcessNetworkId(processNetworkId))
                .test()
                .assertNoErrors()
                .values();

        assertThat(responses, is(notNullValue()));
        assertThat(responses.size(), is(1));

        HelloResponse response = responses.get(0);
        assertThat(response, is(notNullValue()));
        assertThat(response.getMessage(), is(RESP_MSG));

        assertThat(requestHeaders.get(), is(notNullValue()));
        Map<String, Object> headers = Json.decodeValue(requestHeaders.get(), Map.class);
        assertThat(headers.get("businessObject"), is(HDR_BUSINESS_OBJECT));
        assertThat(headers.get("contextualOwner"), is(HDR_CONTEXT_OWNER));
        assertThat(headers.get("processNetworkId"), is(processNetworkId));
        assertThat(headers.get("operationType"), is(HDR_OPERATION_TYPE));
    }

    @Test
    public void testSendEventAppNameDataClassOverride() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseSuccess(eventName);
        DnpContextBuilder builder = fill(header, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        EventClientRx eventClient = createClient(builder);

        String processNetworkId = "test";
        HelloRequest request = new HelloRequest(REQ_MSG);
        List<HelloResponse> responses =
                eventClient.send(eventName, "foo", request, HelloResponse.class,
                            new EventClientRx.HeadersOverride().withProcessNetworkId(processNetworkId))
                        .test()
                        .assertNoErrors()
                        .values();

        assertThat(responses, is(notNullValue()));
        assertThat(responses.size(), is(1));

        HelloResponse response = responses.get(0);
        assertThat(response, is(notNullValue()));
        assertThat(response.getMessage(), is(RESP_MSG));

        assertThat(requestHeaders.get(), is(notNullValue()));
        Map<String, Object> headers = Json.decodeValue(requestHeaders.get(), Map.class);
        assertThat(headers.get("businessObject"), is(HDR_BUSINESS_OBJECT));
        assertThat(headers.get("contextualOwner"), is(HDR_CONTEXT_OWNER));
        assertThat(headers.get("processNetworkId"), is(processNetworkId));
        assertThat(headers.get("operationType"), is(HDR_OPERATION_TYPE));
    }

    @Test
    public void testSendEventDataOverride() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseSuccess(eventName);
        DnpContextBuilder builder = fill(header, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        EventClientRx eventClient = createClient(builder);

        String processNetworkId = "test";
        HelloRequest request = new HelloRequest(REQ_MSG);
        List<String> responses =
                eventClient.send(eventName, request,
                            new EventClientRx.HeadersOverride().withProcessNetworkId(processNetworkId))
                        .test()
                        .assertNoErrors()
                        .values();

        assertThat(responses, is(notNullValue()));
        assertThat(responses.size(), is(1));

        String response = responses.get(0);
        assertThat(response, is(notNullValue()));

        assertThat(requestHeaders.get(), is(notNullValue()));
        Map<String, Object> headers = Json.decodeValue(requestHeaders.get(), Map.class);
        assertThat(headers.get("businessObject"), is(HDR_BUSINESS_OBJECT));
        assertThat(headers.get("contextualOwner"), is(HDR_CONTEXT_OWNER));
        assertThat(headers.get("processNetworkId"), is(processNetworkId));
        assertThat(headers.get("operationType"), is(HDR_OPERATION_TYPE));
    }

    @Test
    public void testSendEventAppNameDataOverride() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseSuccess(eventName);
        DnpContextBuilder builder = fill(header, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        EventClientRx eventClient = createClient(builder);

        String processNetworkId = "test";
        HelloRequest request = new HelloRequest(REQ_MSG);
        List<String> responses =
                eventClient.send(eventName, "foo", request,
                            new EventClientRx.HeadersOverride().withProcessNetworkId(processNetworkId))
                        .test()
                        .assertNoErrors()
                        .values();

        assertThat(responses, is(notNullValue()));
        assertThat(responses.size(), is(1));

        String response = responses.get(0);
        assertThat(response, is(notNullValue()));

        assertThat(requestHeaders.get(), is(notNullValue()));
        Map<String, Object> headers = Json.decodeValue(requestHeaders.get(), Map.class);
        assertThat(headers.get("businessObject"), is(HDR_BUSINESS_OBJECT));
        assertThat(headers.get("contextualOwner"), is(HDR_CONTEXT_OWNER));
        assertThat(headers.get("processNetworkId"), is(processNetworkId));
        assertThat(headers.get("operationType"), is(HDR_OPERATION_TYPE));
    }

    @Test
    public void testSendEventSerializedOverride() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseSuccess(eventName);
        DnpContextBuilder builder = fill(header, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        EventClientRx eventClient = createClient(builder);

        String processNetworkId = "test";
        HelloRequest request = new HelloRequest(REQ_MSG);
        List<String> responses =
                eventClient.send(eventName, Json.encode(request),
                            new EventClientRx.HeadersOverride().withProcessNetworkId(processNetworkId))
                        .test()
                        .assertNoErrors()
                        .values();

        assertThat(responses, is(notNullValue()));
        assertThat(responses.size(), is(1));

        String response = responses.get(0);
        assertThat(response, is(notNullValue()));

        assertThat(requestHeaders.get(), is(notNullValue()));
        Map<String, Object> headers = Json.decodeValue(requestHeaders.get(), Map.class);
        assertThat(headers.get("businessObject"), is(HDR_BUSINESS_OBJECT));
        assertThat(headers.get("contextualOwner"), is(HDR_CONTEXT_OWNER));
        assertThat(headers.get("processNetworkId"), is(processNetworkId));
        assertThat(headers.get("operationType"), is(HDR_OPERATION_TYPE));
    }

    @Test
    public void testSendOverrideNull() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseSuccess(eventName);
        DnpContextBuilder builder = fill(header, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        EventClientRx eventClient = createClient(builder);

        HelloRequest request = new HelloRequest(REQ_MSG);
        List<HelloResponse> responses =
                eventClient.send(eventName, "foo", request, HelloResponse.class, null)
                        .test()
                        .assertNoErrors()
                        .values();

        assertThat(responses, is(notNullValue()));
        assertThat(responses.size(), is(1));

        HelloResponse response = responses.get(0);
        assertThat(response, is(notNullValue()));
        assertThat(response.getMessage(), is(RESP_MSG));
    }

    @Test
    public void testSendObjectRecvObjectError() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseFailure(eventName);
        DnpContextBuilder builder = fill(header, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        EventClientRx eventClient = createClient(builder);

        HelloRequest request = new HelloRequest(REQ_MSG);
        eventClient.send(eventName, request, HelloResponse.class)
                .test()
                .assertError(ex -> ex instanceof BadRequestException
                        && ex.getMessage().equals(ERR_MSG));
    }

    @Test
    public void testSendObjectPrefixError() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseSuccess(eventName);
        var prefixLookupManager = PowerMockito.mock(PrefixLookupManager.class);
        DnpContextBuilder builder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withConfig(defaultConfig)
                .withHeader(header)
                .withLogger(logger)
                .withModuleContext(moduleContext)
                .withPrefixLookupManager(prefixLookupManager)
                .withVertx(vertx);
        EventClientRx eventClient = createClient(builder);
        when(prefixLookupManager.resolveTlRegionPrefixViaRedis(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Route for different region not found.")));
        when(prefixLookupManager.resolvePrefix(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Route not found in local table")));
        when(prefixLookupManager.resolveOlympusPrefix(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Forwarding Route not found.")));
        HelloRequest request = new HelloRequest(REQ_MSG);
        eventClient.send(eventName, request, HelloResponse.class)
                .test()
                .assertError(ex -> ex instanceof NotFoundException);
    }

    @Test
    public void testSendObjectRecvObjectFailure() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForFailure();
        DnpContextBuilder builder = fill(header, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        EventClientRx eventClient = createClient(builder);

        HelloRequest request = new HelloRequest(REQ_MSG);
        eventClient.send(eventName, request, HelloResponse.class)
                .test()
                .assertError(ex -> ex instanceof InternalServerErrorException
                        && Objects.nonNull(ex.getCause())
                        && ex.getCause().getMessage().equals(EVENT_BUS_FAIL_MSG));
    }

    @Test
    public void testSendStringRecvStringSuccess() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseSuccess(eventName);
        DnpContextBuilder builder = fill(header, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        EventClientRx eventClient = createClient(builder);

        HelloRequest request = new HelloRequest(REQ_MSG);
        String requestStr = Json.encode(request);
        List<String> responses = eventClient.send(eventName, requestStr)
                .test()
                .assertNoErrors()
                .values();

        assertThat(responses, is(notNullValue()));
        assertThat(responses.size(), is(1));

        String responseStr = responses.get(0);
        assertThat(responseStr, is(not(emptyOrNullString())));

        HelloResponse response = Json.decodeValue(responseStr, HelloResponse.class);
        assertThat(response, is(notNullValue()));
        assertThat(response.getMessage(), is(RESP_MSG));
    }

    @Test
    public void testSendStringRecvStringError() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseFailure(eventName);
        DnpContextBuilder builder = fill(header, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        EventClientRx eventClient = createClient(builder);

        HelloRequest request = new HelloRequest(REQ_MSG);
        String requestStr = Json.encode(request);
        eventClient.send(eventName, requestStr)
                .test()
                .assertError(ex -> ex instanceof BadRequestException
                        && ex.getMessage().equals(ERR_MSG));
    }

    @Test
    public void testSendStringRecvStringFailure() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForFailure();
        DnpContextBuilder builder = fill(header, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        EventClientRx eventClient = createClient(builder);

        HelloRequest request = new HelloRequest(REQ_MSG);
        String requestStr = Json.encode(request);
        eventClient.send(eventName, requestStr)
                .test()
                .assertError(ex -> ex instanceof InternalServerErrorException
                        && Objects.nonNull(ex.getCause())
                        && ex.getCause().getMessage().equals(EVENT_BUS_FAIL_MSG));
    }

    @Test
    public void testSendConditionSuccess() {
        CommonConditionV1 condition = mockCommonConditionEvent();
        HeadersInternalRequestHeaderV2 headerRequest = createRequestHeader(CONDITION_HANDLER_EVENT);
        DnpContextBuilder builder = fill(headerRequest, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        HeadersInternalResponseHeaderV2 headerResponse = createResponseHeader(CONDITION_HANDLER_EVENT).withIsErr(false);
        String headerStr = Json.encode(headerResponse);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        Message<Object> response = PowerMockito.mock(Message.class);
        PowerMockito.when(response.headers()).thenReturn(headerMap);
        PowerMockito.when(response.body()).thenReturn(Json.encode(new HelloResponse(RESP_MSG)));
        mockEventBusForSuccess(headerResponse);

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.just(response));

        EventClientRx eventClient = createClient(builder);
        eventClient.sendCondition(condition)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSendConditionSuccessWithPrefixNotFound() {
        CommonConditionV1 condition = mockCommonConditionEvent();
        HeadersInternalRequestHeaderV2 headerRequest = createRequestHeader(CONDITION_HANDLER_EVENT);
        DnpContextBuilder builder = fill(headerRequest, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        HeadersInternalResponseHeaderV2 headerResponse = createResponseHeader(CONDITION_HANDLER_EVENT).withIsErr(false);
        String headerStr = Json.encode(headerResponse);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);
        mockEventBusForSuccess(headerResponse);

        Message<Object> response = PowerMockito.mock(Message.class);
        PowerMockito.when(response.headers()).thenReturn(headerMap);
        PowerMockito.when(response.body()).thenReturn(Json.encode(new HelloResponse(RESP_MSG)));

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.just(response));

        EventClientRx eventClient = createClient(builder);
        eventClient.sendCondition(condition)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSendConditionMissingPayloadFailure() {
        HeadersInternalRequestHeaderV2 headerRequest = createRequestHeader(CONDITION_HANDLER_EVENT);

        HeadersInternalResponseHeaderV2 headerResponse = createResponseHeader(CONDITION_HANDLER_EVENT).withIsErr(false);
        String headerStr = Json.encode(headerResponse);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);
        mockEventBusForFailure();
        DnpContextBuilder builder = fill(headerRequest, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        Message<Object> response = PowerMockito.mock(Message.class);
        PowerMockito.when(response.headers()).thenReturn(headerMap);
        PowerMockito.when(response.body()).thenReturn(Json.encode(new HelloResponse(RESP_MSG)));

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.just(response));

        EventClientRx eventClient = createClient(builder);
        eventClient.sendCondition(null)
                .test()
                .assertError(ex -> ex instanceof BadRequestException
                        && ex.getMessage().equals(INVALID_EVENT));
    }

    @Test
    public void testSendConditionWrongPayloadFailure() {
        CommonTransitionV1 notACondition = mockCommonTransitionEvent();
        HeadersInternalRequestHeaderV2 headerRequest = createRequestHeader(CONDITION_HANDLER_EVENT);

        HeadersInternalResponseHeaderV2 headerResponse = createResponseHeader(CONDITION_HANDLER_EVENT).withIsErr(false);
        String headerStr = Json.encode(headerResponse);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);
        mockEventBusForFailure();
        DnpContextBuilder builder = fill(headerRequest, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        Message<Object> response = PowerMockito.mock(Message.class);
        PowerMockito.when(response.headers()).thenReturn(headerMap);
        PowerMockito.when(response.body()).thenReturn(Json.encode(new HelloResponse(RESP_MSG)));

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.just(response));

        EventClientRx eventClient = createClient(builder);
        eventClient.sendCondition(notACondition)
                .test()
                .assertError(ex -> ex instanceof BadRequestException
                        && ex.getMessage().equals(INVALID_EVENT));
    }

    @Test
    public void testSendConditionMissingDataFailure() {
        CommonConditionV1 condition = mockCommonConditionEvent();
        condition.withData(null);
        HeadersInternalRequestHeaderV2 headerRequest = createRequestHeader(CONDITION_HANDLER_EVENT);

        HeadersInternalResponseHeaderV2 headerResponse = createResponseHeader(CONDITION_HANDLER_EVENT).withIsErr(false);
        String headerStr = Json.encode(headerResponse);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);
        mockEventBusForFailure();
        DnpContextBuilder builder = fill(headerRequest, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        Message<Object> response = PowerMockito.mock(Message.class);
        PowerMockito.when(response.headers()).thenReturn(headerMap);
        PowerMockito.when(response.body()).thenReturn(Json.encode(new HelloResponse(RESP_MSG)));

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.just(response));

        EventClientRx eventClient = createClient(builder);
        eventClient.sendCondition(condition)
                .test()
                .assertError(ex -> ex instanceof BadRequestException
                        && ex.getMessage().equals(INVALID_EVENT));
    }

    @Test
    public void testSendTransitionSuccess() {
        CommonTransitionV1 transition = mockCommonTransitionEvent();
        HeadersInternalRequestHeaderV2 headerRequest = createRequestHeader(TRANSITION_HANDLER_EVENT);

        HeadersInternalResponseHeaderV2 headerResponse = createResponseHeader(TRANSITION_HANDLER_EVENT).withIsErr(false);
        String headerStr = Json.encode(headerResponse);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);
        mockEventBusForSuccess(headerResponse);
        DnpContextBuilder builder = fill(headerRequest, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        Message<Object> response = PowerMockito.mock(Message.class);
        PowerMockito.when(response.headers()).thenReturn(headerMap);
        PowerMockito.when(response.body()).thenReturn(Json.encode(new HelloResponse(RESP_MSG)));

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.just(response));

        EventClientRx eventClient = createClient(builder);
        eventClient.sendTransition(transition)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSendTransitionSuccessWithPrefixNotFound() {
        CommonTransitionV1 transition = mockCommonTransitionEvent();
        HeadersInternalRequestHeaderV2 headerRequest = createRequestHeader(TRANSITION_HANDLER_EVENT);

        HeadersInternalResponseHeaderV2 headerResponse = createResponseHeader(TRANSITION_HANDLER_EVENT).withIsErr(false);
        String headerStr = Json.encode(headerResponse);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);
        mockEventBusForSuccess(headerResponse);
        DnpContextBuilder builder = fill(headerRequest, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        Message<Object> response = PowerMockito.mock(Message.class);
        PowerMockito.when(response.headers()).thenReturn(headerMap);
        PowerMockito.when(response.body()).thenReturn(Json.encode(new HelloResponse(RESP_MSG)));

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.just(response));

        EventClientRx eventClient = createClient(builder);
        eventClient.sendTransition(transition)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSendTransitionMissingPayloadFailure() {
        HeadersInternalRequestHeaderV2 headerRequest = createRequestHeader(TRANSITION_HANDLER_EVENT);

        HeadersInternalResponseHeaderV2 headerResponse = createResponseHeader(TRANSITION_HANDLER_EVENT).withIsErr(false);
        String headerStr = Json.encode(headerResponse);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);
        mockEventBusForFailure();
        DnpContextBuilder builder = fill(headerRequest, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        Message<Object> response = PowerMockito.mock(Message.class);
        PowerMockito.when(response.headers()).thenReturn(headerMap);
        PowerMockito.when(response.body()).thenReturn(Json.encode(new HelloResponse(RESP_MSG)));

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.just(response));

        EventClientRx eventClient = createClient(builder);
        eventClient.sendTransition(null)
                .test()
                .assertError(ex -> ex instanceof BadRequestException
                        && ex.getMessage().equals(INVALID_EVENT));
    }

    @Test
    public void testSendTransitionWrongPayloadFailure() {
        HeadersInternalRequestHeaderV2 headerRequest = createRequestHeader(TRANSITION_HANDLER_EVENT);

        HeadersInternalResponseHeaderV2 headerResponse = createResponseHeader(TRANSITION_HANDLER_EVENT).withIsErr(false);
        String headerStr = Json.encode(headerResponse);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);
        mockEventBusForFailure();
        DnpContextBuilder builder = fill(headerRequest, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        Message<Object> response = PowerMockito.mock(Message.class);
        PowerMockito.when(response.headers()).thenReturn(headerMap);
        PowerMockito.when(response.body()).thenReturn(Json.encode(new HelloResponse(RESP_MSG)));

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.just(response));

        EventClientRx eventClient = createClient(builder);
        eventClient.sendTransition(null)
                .test()
                .assertError(ex -> ex instanceof BadRequestException
                        && ex.getMessage().equals(INVALID_EVENT));
    }

    @Test
    public void testSendTransitionMissingDataFailure() {
        CommonTransitionV1 transition = mockCommonTransitionEvent();
        transition.withData(null);
        HeadersInternalRequestHeaderV2 headerRequest = createRequestHeader(TRANSITION_HANDLER_EVENT);

        HeadersInternalResponseHeaderV2 headerResponse = createResponseHeader(TRANSITION_HANDLER_EVENT).withIsErr(false);
        String headerStr = Json.encode(headerResponse);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);
        mockEventBusForFailure();
        DnpContextBuilder builder = fill(headerRequest, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));

        Message<Object> response = PowerMockito.mock(Message.class);
        PowerMockito.when(response.headers()).thenReturn(headerMap);
        PowerMockito.when(response.body()).thenReturn(Json.encode(new HelloResponse(RESP_MSG)));

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.just(response));

        EventClientRx eventClient = createClient(builder);
        eventClient.sendTransition(null)
                .test()
                .assertError(ex -> ex instanceof BadRequestException
                        && ex.getMessage().equals(INVALID_EVENT));
    }

    @Test
    public void testBroadcastSuccess() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForResponseSuccess(eventName);

        DnpContextBuilder builder = fill(header, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
        EventClientRx eventClient = createClient(builder);

        String processNetworkId = "test";
        var headersOverride = new EventClientRx.HeadersOverride().withProcessNetworkId(processNetworkId);
        HelloRequest request = new HelloRequest(REQ_MSG);
        eventClient.broadcast(eventName, "foo", request, headersOverride)
                .test()
                .assertNoErrors();

        assertThat(requestHeaders.get(), is(notNullValue()));
        Map<String, Object> headers = Json.decodeValue(requestHeaders.get(), Map.class);
        assertThat(headers.get("businessObject"), is(HDR_BUSINESS_OBJECT));
        assertThat(headers.get("contextualOwner"), is(HDR_CONTEXT_OWNER));
        assertThat(headers.get("processNetworkId"), is(processNetworkId));
        assertThat(headers.get("operationType"), is(HDR_OPERATION_TYPE));
    }

    @Test
    public void testBroadcastFailure() {
        String eventName = "foo:foo-bar:v1";
        HeadersInternalRequestHeaderV2 header = createRequestHeader(eventName);
        mockEventBusForFailure();

        DnpContextBuilder builder = fill(header, DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
        EventClientRx eventClient = createClient(builder);
        HelloRequest request = new HelloRequest(REQ_MSG);
        eventClient.broadcast(eventName, "foo", request)
                .onErrorResumeNext(ex -> {
                    ex.printStackTrace();
                    assertThat(ex, is(instanceOf(InternalServerErrorException.class)));

                    Throwable cause = ex.getCause();
                    assertThat(cause, is(notNullValue()));
                    assertThat(cause.getMessage(), is(EVENT_BUS_FAIL_MSG));
                    return Completable.error(ex);
                })
                .test()
                .assertError(ex -> ex instanceof InternalServerErrorException);
    }

    private DnpContextBuilder fill(HeadersInternalRequestHeaderV2 header, DnpContextBuilder builder) {
        return builder.withConfig(defaultConfig)
                .withHeader(header)
                .withLogger(logger)
                .withModuleContext(moduleContext)
                .withPrefixLookupManager(prefixLookupManager)
                .withVertx(vertx);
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

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class))).thenAnswer(inv -> {
            DeliveryOptions deliveryOptions = inv.getArgument(2);
            String headerJson = deliveryOptions.getHeaders().get("headerJson");
            requestHeaders.set(headerJson);
            return Single.just(response);
        });
        PowerMockito.when(eventBus.publish(anyString(), any(), any(DeliveryOptions.class))).thenAnswer(inv -> {
            DeliveryOptions deliveryOptions = inv.getArgument(2);
            String headerJson = deliveryOptions.getHeaders().get("headerJson");
            requestHeaders.set(headerJson);
            return eventBus;
        });
    }

    private void mockEventBusForFailure() {
        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.error(new Exception(EVENT_BUS_FAIL_MSG)));
        PowerMockito.when(eventBus.publish(anyString(), any(), any(DeliveryOptions.class)))
                .thenThrow(new RuntimeException(EVENT_BUS_FAIL_MSG));
    }

    private HeadersInternalRequestHeaderV2 createRequestHeader(String eventName) {
        return new HeadersInternalRequestHeaderV2()
                .withBusinessObject(HDR_BUSINESS_OBJECT)
                .withContextualOwner(HDR_CONTEXT_OWNER)
                .withContext(createHeaderContext())
                .withDataspace("default")
                .withEventName(eventName)
                .withLicensePlate("XXYY")
                .withOperationType(HDR_OPERATION_TYPE);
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

    private EventClientRx createClient(DnpContextBuilder builder) {
        return new EventClientRxImpl(builder);
    }

    private CommonConditionV1 mockCommonConditionEvent() {
        return new CommonConditionV1()
                .withData(new com.tracelink.dnp.pojos.common.conditionv1.Data()
                        .withFromState(new WorkflowState().withBaseState("Begin"))
                        .withToState(new WorkflowState().withBaseState("NewState"))
                        .withObjectType("objectType"));
    }

    private CommonTransitionV1 mockCommonTransitionEvent() {
        return new CommonTransitionV1()
                .withData(new com.tracelink.dnp.pojos.common.transitionv1.Data()
                        .withFromState(new com.tracelink.dnp.pojos.common.transitionv1.WorkflowState().withBaseState("Begin"))
                        .withToState(new com.tracelink.dnp.pojos.common.transitionv1.WorkflowState().withBaseState("NewState"))
                        .withObjectType("objectType"));
    }
}
