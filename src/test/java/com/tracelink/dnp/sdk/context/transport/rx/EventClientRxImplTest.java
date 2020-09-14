package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import io.vertx.reactivex.core.eventbus.Message;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;

import java.util.List;
import java.util.Objects;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;

public class EventClientRxImplTest {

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
    
    @Mock
    private TLOpaClient opaClient;

    @Mock
    protected TLPolicyLoader policyLoader;

    private JsonObject defaultConfig;
    private ModuleContext moduleContext;

    private ModuleContext buildModuleContext() {
        return ModuleContext.builder().withApplicationId(uuid()).withAppName("test").build();
    }

    @Before
    public void beforeEach() {
        eventBus = mock(EventBus.class);

        vertx = mock(Vertx.class);
        opaClient = mock(TLOpaClient.class);
        policyLoader = mock(TLPolicyLoader.class);
        PowerMockito.when(vertx.eventBus()).thenReturn(eventBus);

        logger = mock(ContextLogger.class);

        prefixLookupManager = mock(PrefixLookupManager.class);
        PowerMockito.when(prefixLookupManager.getPrefix(anyString(), anyString(), anyString())).thenReturn(Single.just("prefix:"));

        defaultConfig = new JsonObject();
        defaultConfig.put("initialOwner", "test");
        defaultConfig.put("initialInternalDataSpace", "test");
        defaultConfig.put("initialOutboundDataSpace", "test");

        moduleContext = buildModuleContext();
    }

    private DnpContextBuilder fill(HeadersInternalRequestHeaderV2 header, DnpContextBuilder builder) {
        return builder.withConfig(defaultConfig)
                .withHeader(header)
                .withLogger(logger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withPolicyLoader(policyLoader)
                .withOpaClient(opaClient);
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

        assertThat(responses, is(not(nullValue())));
        assertThat(responses.size(), is(1));

        HelloResponse response = responses.get(0);
        assertThat(response, is(not(nullValue())));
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

        assertThat(responses, is(not(nullValue())));
        assertThat(responses.size(), is(1));

        String responseStr = responses.get(0);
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

    private EventClientRx createClient(DnpContextBuilder builder) {
        return new EventClientRxImpl(builder, prefixLookupManager);
    }
}
