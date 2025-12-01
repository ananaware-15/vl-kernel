package com.tracelink.dnp.sdk.context.policy.js;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.Hello;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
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
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class PolicyClientJsTest extends JsTestBase {

    private static final String scriptLocation = "src/test/resources/js/context/policy/policyClientTest.js";
    private static final String ERR_MSG = "Expected error";

    private PolicyClientRx policyClient;
    private DnpContextRx contextSpy;
    private JsTestEntity jsEntity;

    public PolicyClientJsTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        policyClient = PowerMockito.mock(PolicyClientRx.class);
        contextSpy = Mockito.spy(dnpContext);
        PowerMockito.when(contextSpy.policy()).thenReturn(policyClient);

        jsEntity = createEntity(new DnpContextJs(contextSpy, moduleContext));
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
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(response.get("verified"), is(verify));
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));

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

        AtomicBoolean complete = new AtomicBoolean(false);

        jsEntity = createEntity(new DnpContextJs(contextSpy, moduleContext), "handleEventForData");
        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(response.get("verified"), is(verify));
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));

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
        AtomicBoolean complete = new AtomicBoolean(false);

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

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(2)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("Hello from handleEvent: " + policyName));
        assertThat(msgCaptor.getAllValues().get(1),
                is(String.format("Got error: %s : %s", BadRequestException.class.getSimpleName(), ERR_MSG)));
    }

    @Test(timeout = TIMEOUT)
    public void testEvaluateEventSuccess() {
        final String policyName = "my-policy";
        final JsonObject result = JsonObject.fromJson("{\n"
                + "\t\"allow\": true,\n"
                + "\t\"is_user_active\": true\n"
                + "}").get();

        PowerMockito.when(policyClient.evaluate(anyString())).thenAnswer(inv -> {
            String policy = inv.getArgument(0);
            assertThat(policy, is(policyName));
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(policyName);
        AtomicBoolean complete = new AtomicBoolean(false);

        jsEntity = createEntity(new DnpContextJs(contextSpy, moduleContext), "evaluateEvent");
        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    JsonObject actualResult = JsonObject.mapFrom(response.get("result")).orElse(new JsonObject());
                    assertThat(actualResult, is(result));
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(2)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("Hello from evaluateEvent: " + policyName));
        assertThat(msgCaptor.getAllValues().get(1), is("Policy evaluated: " + result.toString()));
    }

    @Test(timeout = TIMEOUT)
    public void testEvaluateEventForDataSuccess() {
        final String policyName = "my-policy";
        final JsonObject result = JsonObject.fromJson("{\n"
                + "\t\"allow\": true,\n"
                + "\t\"is_user_active\": true\n"
                + "}").get();
        final HelloRequest request = new HelloRequest(policyName);

        PowerMockito.when(policyClient.evaluate(anyString(), any(JsonObject.class))).thenAnswer(inv -> {
            String policy = inv.getArgument(0);
            assertThat(policy, is(policyName));

            JsonObject jsonObject = inv.getArgument(1);
            assertThat(jsonObject, is(not(nullValue())));
            assertThat(jsonObject.containsKey("policyInfo"), is(true));

            List<Hello> hellos = jsonObject.listAt("policyInfo", Hello.class);
            assertThat(hellos, is(not(nullValue())));
            assertThat(hellos, is(request.getHello()));
            return Single.just(result);
        });

        AtomicBoolean complete = new AtomicBoolean(false);

        jsEntity = createEntity(new DnpContextJs(contextSpy, moduleContext), "evaluateEventForData");
        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    JsonObject actualResult = JsonObject.mapFrom(response.get("result")).orElse(new JsonObject());
                    assertThat(actualResult, is(result));
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(2)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("Hello from evaluateEventForData: " + policyName));
        assertThat(msgCaptor.getAllValues().get(1), is("Policy evaluated: " + result.toString()));
    }

    private Single<String> asyncExecute(HelloRequest request) {
        String event = Json.encode(request).orElse("");
        return jsEntity.asyncExecute(event);
    }
}
