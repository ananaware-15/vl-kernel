package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.eventbus.Message;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.modules.junit4.PowerMockRunner;
import org.testcontainers.shaded.org.apache.commons.lang.StringUtils;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
public class EventClientJsTest extends JsTestBase {

    private static final String scriptLocation = "src/test/resources/js/context/transport/eventClientTest.js";
    private static final String PREFIX_ERROR = "Failed to resolve prefix for topic=[foo:foo-bar:v1], app=[foo]";
    private static final String REQ_MSG = "DEMO";
    private static final String RESP_MSG = ":RESP";
    private static final String ERR_MSG = "Expected error";

    private JsTestEntity jsEntity;

    public EventClientJsTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        jsEntity = createEntity();
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventSuccess() {
        mockEventBusForResponseSuccess();
        AtomicBoolean complete = new AtomicBoolean(false);

        HelloRequest request = new HelloRequest(REQ_MSG);
        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    HelloResponse response = Json.decodeValue(data, HelloResponse.class).orElse(new HelloResponse());
                    assertThat(response.getMessage(), is(request.getMessage() + ":JS" + RESP_MSG + ":THEN"));
                    assertThat(response.getHello().size(), is(request.getHello().size()));
                    assertThat(response.getHello(), is(request.getHello()));
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventForAppSuccess() {
        mockEventBusForResponseSuccess("myapp");
        AtomicBoolean complete = new AtomicBoolean(false);

        HelloRequest request = new HelloRequest(REQ_MSG);
        jsEntity = createEntity("handleEventForApp");
        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    HelloResponse response = Json.decodeValue(data, HelloResponse.class).orElse(new HelloResponse());
                    assertThat(response.getMessage(), is(request.getMessage() + ":JS" + RESP_MSG + ":THEN"));
                    assertThat(response.getHello().size(), is(request.getHello().size()));
                    assertThat(response.getHello(), is(request.getHello()));
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventBusFail() {
        mockEventBusForResponseFailure();
        AtomicBoolean complete = new AtomicBoolean(false);

        HelloRequest request = new HelloRequest(REQ_MSG);
        asyncExecute(request)
                .doOnError(ex -> {
                    assertThat(ex, is(not(nullValue())));
                    assertThat(ex.getMessage(), is(ERR_MSG));
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertError(ex -> ex instanceof BadRequestException);
        assertThat(complete.get(), is(true));
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventThenThrow() {
        mockEventBusForResponseSuccess();
        AtomicBoolean complete = new AtomicBoolean(false);

        HelloRequest request = new HelloRequest("throwThen");
        asyncExecute(request)
                .doOnError(ex -> {
                    assertThat(ex, is(not(nullValue())));
                    assertThat(ex.getMessage(), is("Bad request"));
                    assertThat(ex.getStackTrace().length, is(greaterThan(0)));
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertError(ex -> ex instanceof BadRequestException);
        assertThat(complete.get(), is(true));
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventThenThrowPrefix() {
        PrefixLookupManagerVertex prefixLookupManager = PowerMockito.mock(PrefixLookupManagerVertex.class);
        when(prefixLookupManager.resolveTlRegionPrefixViaRedis(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Route for different region not found.")));
        when(prefixLookupManager.resolvePrefix(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Route not found in local table")));
        when(prefixLookupManager.resolveOlympusPrefix(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Forwarding Route not found.")));
        HeadersInternalRequestHeaderV2 header = createRequestHeader();
        var dnpContextBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withConfig(defaultConfig)
                .withHeader(header)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withPrefixLookupManager(prefixLookupManager)
                .withVertx(vertx)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler)
                .withVaultKeyLoader(vaultKeyLoader)
                .withPolicyVerifier(mock(PolicyVerifier.class));
        var dnpContext = (DnpContextRx) dnpContextBuilder
                .buildRx()
                .blockingGet();
        var dnpContextJs = new DnpContextJs(dnpContext, moduleContext);
        var jsEntity = createEntity(dnpContextJs);
        mockEventBusForResponseSuccess();
        HelloRequest request = new HelloRequest("handleEventForApp");
        jsEntity.asyncExecute(request)
                .test()
                .awaitCount(1)
                .assertError(ex -> StringUtils.startsWith(ex.getMessage(), PREFIX_ERROR));
    }

    private Single<String> asyncExecute(HelloRequest request) {
        String event = Json.encode(request).orElse("");
        return jsEntity.asyncExecute(event);
    }

    private void mockEventBusForResponseSuccess() {
        mockEventBusForResponseSuccess("foo");
    }

    private void mockEventBusForResponseSuccess(String appName) {
        mockEventBusForSuccess(createResponseHeader(appName).withIsErr(false));
    }

    private void mockEventBusForResponseFailure() {
        mockEventBusForSuccess(createResponseHeader("foo")
                .withIsErr(true).withErrMsg(ERR_MSG).withExceptionName(BadRequestException.class.getSimpleName()));
    }

    @SuppressWarnings("unchecked")
    private void mockEventBusForSuccess(HeadersInternalResponseHeaderV2 header) {
        String headerStr = io.vertx.core.json.Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenAnswer(inv -> {
                    String address = inv.getArgument(0);
                    assertThat(address, is(header.getContext().getAppName() + ":" + header.getEventName()));

                    String reqJson = inv.getArgument(1);
                    HelloRequest helloRequest =
                            Json.decodeValue(reqJson, HelloRequest.class).orElse(new HelloRequest());
                    HelloResponse helloResponse = new HelloResponse(helloRequest.getMessage() + RESP_MSG);
                    helloResponse.setHello(helloRequest.getHello());

                    Message<Object> response = PowerMockito.mock(Message.class);
                    PowerMockito.when(response.headers()).thenReturn(headerMap);
                    PowerMockito.when(response.body()).thenReturn(io.vertx.core.json.Json.encode(helloResponse));
                    return Single.just(response);
                });
    }
}
