package com.tracelink.dnp.sdk.context.js.rx;

import com.tracelink.dnp.api.context.js.rx.JavaScriptClientRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class JavaScriptClientRxImplTest extends JsTestBase {

    private String handler = Try.of(() ->
            Files.readString(Paths.get("src/test/resources/js/entity/asyncExecute.js"))).get();
    private String handlerWithContext =
            "function handleEvent(context, event) {\n" +
                    "    if (event.message === 'fail') {\n" +
                    "        throw new Error(event.message);\n" +
                    "    }\n" +
                    "\n" +
                    "    var data = {\n" +
                    "        'message': 'handleEvent-' + event.message + context.log().getLicensePlate()\n" +
                    "    };" +
                    "\n" +
                    "    return new Promise((resolve, reject) => {\n" +
                    "        setTimeout(function() {\n" +
                    "            if (event.message === 'reject') {\n" +
                    "                reject(new Error(event.message));\n" +
                    "            } else {\n" +
                    "                resolve(data);\n" +
                    "            }\n" +
                    "        }, 0);\n" +
                    "    });\n" +
                    "}";

    @Test(timeout = TIMEOUT)
    public void executeSuccess() {
        String msg = uuid();
        Single<String> execute = execute(msg, handler, null);
        execute.flatMap(res -> Json.decodeValue(res, Map.class).toSingle())
                .map(map -> map.get("message"))
                .test()
                .assertValue(val -> val.equals("asyncExec-" + msg));
    }

    @Test(timeout = TIMEOUT)
    public void executeFail() {
        String msg = "fail";
        Single<String> execute = execute(msg, handler, null);
        execute.test()
                .assertError(throwable -> throwable instanceof InternalServerErrorException)
                .assertError(throwable -> throwable.getMessage().startsWith("JavaScript error 'Error: fail'"));
    }

    @Test(timeout = TIMEOUT)
    public void executeWithContextSuccess() {
        String msg = uuid();
        Single<String> execute = execute(msg, handlerWithContext, dnpContextJs);
        execute.flatMap(res -> Json.decodeValue(res, Map.class).toSingle())
                .map(map -> map.get("message"))
                .test()
                .assertValue(val -> val.equals("handleEvent-" + msg + dnpContextJs.log().getLicensePlate()));
    }

    @Test(timeout = TIMEOUT)
    public void executeWithContextFail() {
        String msg = "fail";
        Single<String> execute = execute(msg, handlerWithContext, dnpContextJs);
        execute.test()
                .assertError(throwable -> throwable instanceof InternalServerErrorException)
                .assertError(throwable -> throwable.getMessage().startsWith("JavaScript error 'Error: fail'"));
    }

    private Single<String> execute(String msg, String sourceCode, DnpContextJs jsContext) {
        JavaScriptClientRx jsClient = createJavaScriptClient();
        Value event = createEvent(msg);
        return Objects.isNull(jsContext)
               ? jsClient.execute(sourceCode, "handleEvent", event)
               : jsClient.execute(sourceCode, "handleEvent", dnpContextJs, event);
    }

    private JavaScriptClientRx createJavaScriptClient() {
        DnpContextBuilder builder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(vertx)
                .withModuleContext(buildModuleContext())
                .withLogger(contextLogger);
        return new JavaScriptClientRxImpl(builder);
    }

    private Value createEvent(String message) {
        return Try.success(message)
                .map((Function<String, HelloRequest>) HelloRequest::new)
                .flatMap(Json::encode)
                .map(JsUtils::wrapObjectForJavaScript)
                .getOrElseGet(ex -> Value.asValue(message));
    }
}