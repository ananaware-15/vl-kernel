package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.graal.GraalEventContext;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.eventbus.Message;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({MPFConfigRetrieverRegistry.class, ProducerRegistry.class, KafkaProducer.class})
public class EventClientJsTest extends JsTestBase {

    private static final long TIMEOUT = 10000;
    private static final String scriptLocation = "src/test/resources/js/context/event/eventClientTest.js";
    private static final String REQ_MSG = "DEMO";
    private static final String RESP_MSG = ":RESP";
    private static final String ERR_MSG = "Expected error";

    private GraalEventContext graalEventContext;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        graalEventContext = createEventContext(scriptLocation);
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventSuccess() {
        mockEventBusForResponseSuccess();
        AtomicBoolean complete = new AtomicBoolean(false);

        HelloRequest request = new HelloRequest(REQ_MSG);
        String event = Json.encode(request).orElse("");
        graalEventContext.handleEvent(event)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    HelloResponse response = Json.decodeValue(data, HelloResponse.class).orElse(new HelloResponse());
                    assertThat(response.getMessage(), is(request.getMessage() + ":JS" + RESP_MSG + ":THEN"));
                    assertThat(response.getHello().size(), is(request.getHello().size()));
                    assertThat(response.getHello(), is(request.getHello()));
                    complete.set(true);
                })
                .test()
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventForAppSuccess() {
        mockEventBusForResponseSuccess("myapp");
        AtomicBoolean complete = new AtomicBoolean(false);

        var graalEventContext = createEventContext(dnpContextJs, scriptLocation, "handleEventForApp");

        HelloRequest request = new HelloRequest(REQ_MSG);
        String event = Json.encode(request).orElse("");
        graalEventContext.handleEvent(event)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    HelloResponse response = Json.decodeValue(data, HelloResponse.class).orElse(new HelloResponse());
                    assertThat(response.getMessage(), is(request.getMessage() + ":JS" + RESP_MSG + ":THEN"));
                    assertThat(response.getHello().size(), is(request.getHello().size()));
                    assertThat(response.getHello(), is(request.getHello()));
                    complete.set(true);
                })
                .test()
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventBusFail() {
        mockEventBusForResponseFailure();
        AtomicBoolean complete = new AtomicBoolean(false);

        HelloRequest request = new HelloRequest(REQ_MSG);
        String event = Json.encode(request).orElse("");
        graalEventContext.handleEvent(event)
                .doOnError(ex -> {
                    assertThat(ex, is(not(nullValue())));
                    assertThat(ex.getMessage(), is(ERR_MSG));
                    complete.set(true);
                })
                .test()
                .assertError(ex -> ex instanceof BadRequestException);
        assertThat(complete.get(), is(true));
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventThenThrow() {
        mockEventBusForResponseSuccess();
        AtomicBoolean complete = new AtomicBoolean(false);

        HelloRequest request = new HelloRequest("throwThen");
        String event = Json.encode(request).orElse("");
        graalEventContext.handleEvent(event)
                .doOnError(ex -> {
                    assertThat(ex, is(not(nullValue())));
                    assertThat(ex.getMessage(), startsWith("[foo:foo-bar:v1] JavaScript error 'Error: Bad request'"));
                    complete.set(true);
                })
                .test()
                .assertError(ex -> ex instanceof IllegalArgumentException);
        assertThat(complete.get(), is(true));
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
                    HelloRequest helloRequest = Json.decodeValue(reqJson, HelloRequest.class).orElse(new HelloRequest());
                    HelloResponse helloResponse = new HelloResponse(helloRequest.getMessage() + RESP_MSG);
                    helloResponse.setHello(helloRequest.getHello());

                    Message<Object> response = PowerMockito.mock(Message.class);
                    PowerMockito.when(response.headers()).thenReturn(headerMap);
                    PowerMockito.when(response.body()).thenReturn(io.vertx.core.json.Json.encode(helloResponse));
                    return Single.just(response);
                });
    }
}
