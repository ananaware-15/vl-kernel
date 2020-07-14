package com.tracelink.dnp.sdk.context.transport.js;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.oracle.truffle.js.runtime.JSErrorType;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.js.DnpContextJsImpl;
import com.tracelink.dnp.sdk.context.js.JsError;
import com.tracelink.dnp.sdk.context.js.JsPromiseImpl;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.eventbus.Message;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyExecutable;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.tracelink.dnp.utils.ResourceUtils.loadResource;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class EventClientJsTest extends JsTestBase {

    private static final long TIMEOUT = 10000;
    private static final String REQ_MSG = "DEMO";
    private static final String RESP_MSG = ":RESP";
    private static final String ERR_MSG = "Expected error";

    private Context context;
    private Value handleEventFunction;
    private DnpContextJsImpl dnpContextJs;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        RxJavaPlugins.setIoSchedulerHandler(scheduler -> Schedulers.trampoline());

        context = createContext();
        context.eval(Source.create(LANG, loadResource("/js/context/event/eventClientTest.js")));

        handleEventFunction = context.getBindings(LANG).getMember("handleEvent");
        dnpContextJs = new DnpContextJsImpl(dnpContext).init(context);
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventSuccess() {
        mockEventBusForResponseSuccess();

        HelloRequest request = new HelloRequest(REQ_MSG);
        Value event = JsUtils.wrapObjectForJavaScript(request);

        var result = Try.of(() -> handleEventFunction.execute(dnpContextJs, event));
        assertThat(result.isSuccess(), is(true));

        final CompletableFuture<String> future = new CompletableFuture<>();
        var promise = result.get();
        promise.invokeMember("then", (ProxyExecutable) (arguments) -> {
            Value arg = arguments[0];
            String json = getPromiseValue(arg);
            Map<String, Object> valMap = Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT)
                    .getOrElseGet(ex -> getJsErrorMap("Return decode error", ex));

            if (JsPromiseImpl.SIG.equals(valMap.get("id"))) {
                future.completeExceptionally(JsError.fromMap(valMap).toThrowable());
            } else {
                future.complete(json);
            }

            return null;
        }, (ProxyExecutable) (arguments) -> {
            fail("Promise should have been resolved");
            return null;
        });

        RxUtils.fromFuture(future)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    HelloResponse response = Json.decodeValue(data, HelloResponse.class).orElse(new HelloResponse());
                    assertThat(response.getMessage(), is(request.getMessage() + ":JS" + RESP_MSG + ":THEN"));
                    assertThat(response.getHello().size(), is(request.getHello().size()));
                    assertThat(response.getHello(), is(request.getHello()));
                })
                .test()
                .assertNoErrors();
        assertThat(future.isDone(), is(true));
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventForAppSuccess() {
        mockEventBusForResponseSuccess("myapp");

        HelloRequest request = new HelloRequest(REQ_MSG);
        Value event = JsUtils.wrapObjectForJavaScript(request);

        Value handleEventFunction = context.getBindings(LANG).getMember("handleEventForApp");
        var result = Try.of(() -> handleEventFunction.execute(dnpContextJs, event));
        assertThat(result.isSuccess(), is(true));

        final CompletableFuture<String> future = new CompletableFuture<>();
        var promise = result.get();
        promise.invokeMember("then", (ProxyExecutable) (arguments) -> {
            Value arg = arguments[0];
            String json = getPromiseValue(arg);
            Map<String, Object> valMap = Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT)
                    .getOrElseGet(ex -> getJsErrorMap("Return decode error", ex));

            if (JsPromiseImpl.SIG.equals(valMap.get("id"))) {
                future.completeExceptionally(JsError.fromMap(valMap).toThrowable());
            } else {
                future.complete(json);
            }

            return null;
        }, (ProxyExecutable) (arguments) -> {
            fail("Promise should have been resolved");
            return null;
        });

        RxUtils.fromFuture(future)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    HelloResponse response = Json.decodeValue(data, HelloResponse.class).orElse(new HelloResponse());
                    assertThat(response.getMessage(), is(request.getMessage() + ":JS" + RESP_MSG + ":THEN"));
                    assertThat(response.getHello().size(), is(request.getHello().size()));
                    assertThat(response.getHello(), is(request.getHello()));
                })
                .test()
                .assertNoErrors();
        assertThat(future.isDone(), is(true));
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventBusFail() {
        mockEventBusForResponseFailure();

        HelloRequest request = new HelloRequest(REQ_MSG);
        Value event = JsUtils.wrapObjectForJavaScript(request);

        var result = Try.of(() -> handleEventFunction.execute(dnpContextJs, event));
        assertThat(result.isSuccess(), is(true));

        final CompletableFuture<String> future = new CompletableFuture<>();
        var promise = result.get();
        promise.invokeMember("then", (ProxyExecutable) (arguments) -> {
            fail("Promise should have been rejected");
            return null;
        }, (ProxyExecutable) (arguments) -> {
            Value arg = arguments[0];
            String json = getPromiseValue(arg);
            Map<String, Object> valMap = Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT)
                    .getOrElseGet(ex -> getJsErrorMap("Return decode error", ex));

            if (JsPromiseImpl.SIG.equals(valMap.get("id"))) {
                future.completeExceptionally(JsError.fromMap(valMap).toThrowable());
            } else {
                future.complete(json);
            }

            return null;
        });

        RxUtils.fromFuture(future)
                .doOnError(ex -> {
                    assertThat(ex, is(not(nullValue())));
                    assertThat(ex.getMessage(), is(ERR_MSG));
                })
                .test()
                .assertError(ex -> ex instanceof BadRequestException);
        assertThat(future.isDone(), is(true));
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventThenThrow() {
        mockEventBusForResponseSuccess();

        HelloRequest request = new HelloRequest("throwThen");
        Value event = JsUtils.wrapObjectForJavaScript(request);

        var result = Try.of(() -> handleEventFunction.execute(dnpContextJs, event));
        assertThat(result.isSuccess(), is(true));

        final CompletableFuture<String> future = new CompletableFuture<>();
        var promise = result.get();
        promise.invokeMember("then", (ProxyExecutable) (arguments) -> {
            fail("Promise should have been rejected");
            return null;
        }, (ProxyExecutable) (arguments) -> {
            Value arg = arguments[0];
            String json = getPromiseValue(arg);
            Map<String, Object> valMap = Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT)
                    .getOrElseGet(ex -> getJsErrorMap("Return decode error", ex));

            if (JsPromiseImpl.SIG.equals(valMap.get("id"))) {
                future.completeExceptionally(JsError.fromMap(valMap).toThrowable());
            } else {
                future.complete(json);
            }

            return null;
        });

        RxUtils.fromFuture(future)
                .doOnError(ex -> {
                    assertThat(ex, is(not(nullValue())));
                    assertThat(ex.getMessage(), startsWith("JavaScript error 'Error: Bad request'"));
                })
                .test()
                .assertError(ex -> ex instanceof InternalServerErrorException);
        assertThat(future.isDone(), is(true));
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

    private String getPromiseValue(Value arg) {
        String json;
        if (arg.isNull()) {
            json = getJsErrorJson("Invalid JavaScript handler, return missing");
        } else {
            json = Try.of(() -> arg.as(Map.class))
                    .filter(map -> !map.isEmpty())
                    .flatMap(Json::encode)
                    .getOrElseGet(ex -> {
                        String innerJson = "";
                        // Possibly a JavaScript error
                        if (arg.hasMember("name") && arg.hasMember("message")) {
                            String name = arg.getMember("name").asString();
                            String message = arg.getMember("message").asString();
                            String stack = Try.ofNullable(arg.getMember("stack"))
                                    .mapTry(Value::asString)
                                    .map(st -> st.split("\n"))
                                    .map((Function<String[], List<String>>) Lists::newArrayList)
                                    .map(list -> {
                                        list.remove(0);
                                        list = list.stream().map(String::trim).collect(Collectors.toList());
                                        return String.join("\t", list);
                                    })
                                    .getOrElseGet(th -> "");

                            // If "name" is a JSErrorType then this is a JavaScript error
                            innerJson = Try.of(() -> JSErrorType.valueOf(name))
                                    .map(err -> "JavaScript error '" + name + ": " + message + "' " + stack)
                                    .map(this::getJsErrorJson)
                                    .getOrElseGet(th -> "");
                        }

                        if (StringUtils.isEmpty(innerJson)) {
                            innerJson = Try.of(arg::asString)
                                    .getOrElseGet(th -> getJsErrorJson("JavaScript unknown error"));
                        }

                        return innerJson;
                    });
        }

        return json;
    }

    private JsError getJsError(String message) {
        return new JsError(new InternalServerErrorException(message));
    }

    @SuppressWarnings("SameParameterValue")
    private Map<String, Object> getJsErrorMap(String message, Throwable cause) {
        return Try.success(new InternalServerErrorException(message, cause))
                .map((Function<Throwable, JsError>) JsError::new)
                .flatMap(ex -> Json.convertValue(ex, TypeReferences.MAP_STRING_OBJECT))
                .getOrElseGet(ex -> Maps.newHashMap());
    }

    private String getJsErrorJson(String message) {
        return getJsError(message).toString();
    }
}
