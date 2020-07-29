package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.graalvm.polyglot.TypeLiteral;
import org.graalvm.polyglot.Value;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class JsEntityTest extends JsTestBase {

    private static final String scriptLocationBase = "src/test/resources/js/entity/";
    private static final String funcName = "handleEvent";

    @Test(timeout = TIMEOUT)
    public void executeSuccess() {
        JsEntity jsEntity = createJsEntity("execute.js");
        executeSuccess(jsEntity);
    }

    private void executeSuccess(JsEntity jsEntity) {
        String msg = uuid();
        Value event = createEvent(msg);

        Try<Value> execute = jsEntity.execute(contextPool, dnpContextJs, funcName, event);
        assertThat(execute.isSuccess(), is(true));

        Map<String, Object> result = execute.get().as(new MapType());
        assertThat(result, is(not(nullValue())));
        assertThat(result.get("message"), is("exec-" + msg));
    }

    @Test(timeout = TIMEOUT)
    public void executeFail() {
        JsEntity jsEntity = createJsEntity("execute.js");
        executeFail(jsEntity);
    }

    private void executeFail(JsEntity jsEntity) {
        String msg = "fail";
        Value event = createEvent(msg);

        Try<Value> execute = jsEntity.execute(contextPool, dnpContextJs, funcName, event);
        assertThat(execute.isSuccess(), is(false));
        assertThat(execute.getCause(), is(instanceOf(InternalServerErrorException.class)));
        assertThat(execute.getCause().getMessage(), startsWith("JavaScript error 'Error: fail'"));
    }

    @Test(timeout = TIMEOUT)
    public void asyncExecuteSuccess() {
        JsEntity jsEntity = createJsEntity("asyncExecute.js");
        asyncExecuteSuccess(jsEntity);
    }

    private void asyncExecuteSuccess(JsEntity jsEntity) {
        String msg = uuid();
        Value event = createEvent(msg);

        jsEntity.asyncExecute(contextPool, dnpContextJs, funcName, event)
                .doOnSuccess(str -> {
                    assertThat(str, is(not(emptyOrNullString())));
                    Map<String, Object> map =
                            Json.decodeValue(str, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("message"), is("asyncExec-" + msg));
                })
                .test()
                .assertNoErrors();
    }

    @Test(timeout = TIMEOUT)
    public void asyncExecuteFail() {
        JsEntity jsEntity = createJsEntity("asyncExecute.js");
        asyncExecuteFail(jsEntity);
    }

    private void asyncExecuteFail(JsEntity jsEntity) {
        String msg = "fail";
        Value event = createEvent(msg);

        jsEntity.asyncExecute(contextPool, dnpContextJs, funcName, event)
                .doOnError(ex -> {
                    assertThat(ex, is(instanceOf(InternalServerErrorException.class)));
                    assertThat(ex.getMessage(), startsWith("JavaScript error 'Error: fail'"));
                })
                .test()
                .assertError(InternalServerErrorException.class);
    }

    @Test(timeout = TIMEOUT)
    public void asyncExecuteReject() {
        JsEntity jsEntity = createJsEntity("asyncExecute.js");
        asyncExecuteReject(jsEntity);
    }

    private void asyncExecuteReject(JsEntity jsEntity) {
        String msg = "reject";
        Value event = createEvent(msg);

        jsEntity.asyncExecute(contextPool, dnpContextJs, funcName, event)
                .doOnError(ex -> {
                    assertThat(ex, is(instanceOf(InternalServerErrorException.class)));
                    assertThat(ex.getMessage(), startsWith("JavaScript error 'Error: reject'"));
                })
                .test()
                .assertError(InternalServerErrorException.class);
    }

    @Test(timeout = TIMEOUT)
    public void loadTest() {
        // This test runs the above tests repeatedly, reusing the same Context over and over
        JsEntity jsEntity = createJsEntity("execute.js");
        JsEntity jsEntityAsync = createJsEntity("asyncExecute.js");

        AtomicInteger numExec = new AtomicInteger();
        AtomicInteger numAsyncExec = new AtomicInteger();

        final int count = 50;
        IntStream.range(0, count).forEach(i -> {
            switch (i % 5) {
                case 0:
                    numExec.incrementAndGet();
                    executeSuccess(jsEntity);
                    break;

                case 1:
                    numExec.incrementAndGet();
                    executeFail(jsEntity);
                    break;

                case 2:
                    numAsyncExec.incrementAndGet();
                    asyncExecuteSuccess(jsEntityAsync);
                    break;

                case 3:
                    numAsyncExec.incrementAndGet();
                    asyncExecuteFail(jsEntityAsync);
                    break;

                case 4:
                    numAsyncExec.incrementAndGet();
                    asyncExecuteReject(jsEntityAsync);
                    break;
            }
        });

        assertThat(numExec.get() + numAsyncExec.get(), is(count));
    }

    private JsEntity createJsEntity(String scriptName) {
        return new JsEntity(scriptLocationBase + scriptName);
    }

    private Value createEvent(String message) {
        return Try.success(message)
                .map((Function<String, HelloRequest>) HelloRequest::new)
                .flatMap(Json::encode)
                .map(JsUtils::wrapObjectForJavaScript)
                .getOrElseGet(ex -> Value.asValue(message));
    }

    public static class MapType extends TypeLiteral<Map<String, Object>> {
    }
}
