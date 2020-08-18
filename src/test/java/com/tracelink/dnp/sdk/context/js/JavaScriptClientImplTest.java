package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.js.JavaScriptClient;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import org.graalvm.polyglot.Value;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Objects;
import java.util.function.Function;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class JavaScriptClientImplTest extends JsTestBase {

    private String handler = Try.of(() ->
            Files.readString(Paths.get("src/test/resources/js/entity/execute.js"))).get();
    private String handlerWithContext =
            "function handleEvent(context, event) {\n" +
                    "    if (event.message === 'fail') {\n" +
                    "        throw new Error(event.message);\n" +
                    "    }" +
                    "    return 'handleEvent-' + event.message + context.log().getLicensePlate()\n" +
                    "}";

    @Test(timeout = TIMEOUT)
    public void executeSuccess() {
        String msg = uuid();
        Try<String> execute = execute(msg, handler, null);
        assertThat(execute.get(), is("exec-" + msg));
    }

    @Test(timeout = TIMEOUT)
    public void executeFail() {
        String msg = "fail";
        Try<String> execute = execute(msg, handler, null);
        assertThat(execute.isSuccess(), is(false));
        assertThat(execute.getCause(), is(instanceOf(InternalServerErrorException.class)));
        assertThat(execute.getCause().getMessage(), startsWith("JavaScript error 'Error: fail'"));
    }

    @Test(timeout = TIMEOUT)
    public void executeWithContextSuccess() {
        String msg = uuid();
        Try<String> execute = execute(msg, handlerWithContext, dnpContextJs);
        assertThat(execute.get(), is("handleEvent-" + msg + dnpContextJs.log().getLicensePlate()));
    }

    @Test(timeout = TIMEOUT)
    public void executeWithContextFail() {
        String msg = "fail";
        Try<String> execute = execute(msg, handlerWithContext, dnpContextJs);
        assertThat(execute.isSuccess(), is(false));
        assertThat(execute.getCause(), is(instanceOf(InternalServerErrorException.class)));
        assertThat(execute.getCause().getMessage(), startsWith("JavaScript error 'Error: fail'"));
    }

    private Try<String> execute(String msg, String sourceCode, DnpContextJs jsContext) {
        JavaScriptClient jsClient = createJavaScriptClient();
        Value event = createEvent(msg);
        return Objects.isNull(jsContext)
               ? jsClient.execute(sourceCode, "handleEvent", event)
               : jsClient.execute(sourceCode, "handleEvent", dnpContextJs, event);
    }

    private JavaScriptClient createJavaScriptClient() {
        DnpContextBuilder builder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX)
                .withVertx(vertx)
                .withModuleContext(buildModuleContext())
                .withLogger(contextLogger);
        return new JavaScriptClientImpl(builder);
    }

    private Value createEvent(String message) {
        return Try.success(message)
                .map((Function<String, HelloRequest>) HelloRequest::new)
                .flatMap(Json::encode)
                .map(JsUtils::wrapObjectForJavaScript)
                .getOrElseGet(ex -> Value.asValue(message));
    }
}