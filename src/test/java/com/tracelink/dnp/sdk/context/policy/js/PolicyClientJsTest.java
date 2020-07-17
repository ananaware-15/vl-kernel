package com.tracelink.dnp.sdk.context.policy.js;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsError;
import com.tracelink.dnp.sdk.context.js.JsPromiseBase;
import com.tracelink.dnp.sdk.models.Hello;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyExecutable;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static com.tracelink.dnp.utils.ResourceUtils.loadResource;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class PolicyClientJsTest extends JsTestBase {

    private static final long TIMEOUT = 10000;
    private static final String ERR_MSG = "Expected error";

    private PolicyClientRx policyClient;
    private Context context;
    private Value handleEventFunction;
    private DnpContextJs dnpContextJs;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        policyClient = PowerMockito.mock(PolicyClientRx.class);
        DnpContextRx contextSpy = Mockito.spy(dnpContext);
        PowerMockito.when(contextSpy.policy()).thenReturn(policyClient);

        context = createContext();
        context.eval(Source.create(LANG, loadResource("/js/context/policy/policyClientTest.js")));

        handleEventFunction = context.getBindings(LANG).getMember("handleEvent");
        dnpContextJs = new DnpContextJs(contextSpy).init(context);
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventSuccess() {
        final String policyName = "my-policy";
        final boolean verify = true;

        PowerMockito.when(policyClient.verify(anyString())).thenAnswer(inv -> {
            String policy = inv.getArgument(0);
            assertThat(policy, is(policyName));
            return Single.just(verify);
        });

        HelloRequest request = new HelloRequest(policyName);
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

            if (JsPromiseBase.SIG.equals(valMap.get("id"))) {
                future.completeExceptionally(JsError.fromMap(valMap).toThrowable());
            } else {
                future.complete(json);
            }

            return null;
        }, (ProxyExecutable) (arguments) -> {
            String json = getPromiseValue(arguments[0]);
            fail("Promise should have been resolved, instead got: " + json);
            future.completeExceptionally(new Exception(json));
            return null;
        });

        RxUtils.fromFuture(future)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response = Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(response.get("verified"), is(verify));
                })
                .test()
                .assertNoErrors();
        assertThat(future.isDone(), is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(2)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("Hello from handleEvent: " + policyName));
        assertThat(msgCaptor.getAllValues().get(1), is("Policy verified: " + verify));
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventForDataSuccess() {
        final String policyName = "my-policy";
        final boolean verify = true;
        final HelloRequest request = new HelloRequest(policyName);

        PowerMockito.when(policyClient.verify(anyString(), any(JsonObject.class))).thenAnswer(inv -> {
            String policy = inv.getArgument(0);
            assertThat(policy, is(policyName));

            JsonObject jsonObject = inv.getArgument(1);
            assertThat(jsonObject, is(not(nullValue())));
            assertThat(jsonObject.containsKey("policyInfo"), is(true));

            List<Hello> hellos = jsonObject.listAt("policyInfo", Hello.class);
            assertThat(hellos, is(not(nullValue())));
            assertThat(hellos, is(request.getHello()));
            return Single.just(verify);
        });

        Value event = JsUtils.wrapObjectForJavaScript(request);

        Value handleEventFunction = context.getBindings(LANG).getMember("handleEventForData");
        var result = Try.of(() -> handleEventFunction.execute(dnpContextJs, event));
        assertThat(result.isSuccess(), is(true));

        final CompletableFuture<String> future = new CompletableFuture<>();
        var promise = result.get();
        promise.invokeMember("then", (ProxyExecutable) (arguments) -> {
            Value arg = arguments[0];
            String json = getPromiseValue(arg);
            Map<String, Object> valMap = Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT)
                    .getOrElseGet(ex -> getJsErrorMap("Return decode error", ex));

            if (JsPromiseBase.SIG.equals(valMap.get("id"))) {
                future.completeExceptionally(JsError.fromMap(valMap).toThrowable());
            } else {
                future.complete(json);
            }

            return null;
        }, (ProxyExecutable) (arguments) -> {
            String json = getPromiseValue(arguments[0]);
            fail("Promise should have been resolved, instead got: " + json);
            future.completeExceptionally(new Exception(json));
            return null;
        });

        RxUtils.fromFuture(future)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response = Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(response.get("verified"), is(verify));
                })
                .test()
                .assertNoErrors();
        assertThat(future.isDone(), is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(2)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("Hello from handleEventForData: " + policyName));
        assertThat(msgCaptor.getAllValues().get(1), is("Policy verified: " + verify));
    }

    @Test(timeout = TIMEOUT)
    public void testHandleEventFailure() {
        final String policyName = "my-policy";

        PowerMockito.when(policyClient.verify(anyString())).thenAnswer(inv -> {
            String policy = inv.getArgument(0);
            assertThat(policy, is(policyName));
            return Single.error(new BadRequestException(ERR_MSG));
        });

        HelloRequest request = new HelloRequest(policyName);
        Value event = JsUtils.wrapObjectForJavaScript(request);

        var result = Try.of(() -> handleEventFunction.execute(dnpContextJs, event));
        assertThat(result.isSuccess(), is(true));

        final CompletableFuture<String> future = new CompletableFuture<>();
        var promise = result.get();
        promise.invokeMember("then", (ProxyExecutable) (arguments) -> {
            String json = getPromiseValue(arguments[0]);
            fail("Promise should have been rejected, instead got: " + json);
            future.complete(json);
            return null;
        }, (ProxyExecutable) (arguments) -> {
            Value arg = arguments[0];
            String json = getPromiseValue(arg);
            Map<String, Object> valMap = Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT)
                    .getOrElseGet(ex -> getJsErrorMap("Return decode error", ex));

            if (JsPromiseBase.SIG.equals(valMap.get("id"))) {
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

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(2)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("Hello from handleEvent: " + policyName));
        assertThat(msgCaptor.getAllValues().get(1),
                is(String.format("Got error: %s : %s", BadRequestException.class.getName(), ERR_MSG)));
    }
}
