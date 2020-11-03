package com.tracelink.dnp.sdk.context.js.rx;

import com.tracelink.dnp.api.context.js.rx.JavaScriptClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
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

import static com.tracelink.dnp.utils.DnpUtils.uuid;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class JavaScriptClientRxImplTest extends JsTestBase {

    private final String handler = Try.of(() ->
            Files.readString(Paths.get("src/test/resources/js/entity/asyncExecute.js"))).get();
    private final String handlerWithContext =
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
                .assertError(throwable -> throwable instanceof BadRequestException)
                .assertError(throwable -> throwable.getMessage().startsWith("JavaScript error 'Error: fail'"));
    }

    @Test(timeout = TIMEOUT)
    public void executeWithContextSuccess() {
        String msg = uuid();
        Single<String> execute = execute(msg, handlerWithContext, dnpContext);
        execute.flatMap(res -> Json.decodeValue(res, Map.class).toSingle())
                .doOnSuccess(System.out::println)
                .map(map -> map.get("message"))
                .test()
                .assertValue(val -> val.equals("handleEvent-" + msg + dnpContext.log().getLicensePlate()));
    }

    @Test(timeout = TIMEOUT)
    public void executeWithContextFail() {
        String msg = "fail";
        Single<String> execute = execute(msg, handlerWithContext, dnpContext);
        execute.test()
                .assertError(throwable -> throwable instanceof BadRequestException)
                .assertError(throwable -> throwable.getMessage().startsWith("JavaScript error 'Error: fail'"));
    }

    @Test(timeout = TIMEOUT)
    public void executeWithLongValues() {
        String codeToExecute = "function handleEvent(context, event) {\n" +
                "    console.log('***** Hello from handleEvent: ' + event);\n" +
                "    var response = {\n" +
                "         \"aptBusinessObjectId\" :\"karate-000001\" ,\n" +
                "         \"incidentSummary\" : \"Incident- created by Karate Tests\",\n" +
                "         \"createdByDepartment\" : \"Karate department\",\n" +
                "         \"dateSubmitted\" : 1603196925224\n" +
                "        \n" +
                "      }\n;\n" +
                "    console.log('***** Returning stringify response: ' + JSON.stringify(response));\n" +
                "    return response;\n" +
                "}";
        String msg = "testLong";
        Single<String> execute = execute(msg, codeToExecute, dnpContext);
        execute.doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors()
                .assertValue(res -> JsonObject.fromJson(res).get().getLong("dateSubmitted") == 1603196925224L);
    }

    private Single<String> execute(String msg, String sourceCode, DnpContextRx dnpContextRx) {
        JavaScriptClientRx jsClient = createJavaScriptClient();
        return Objects.isNull(dnpContextRx)
               ? jsClient.execute(sourceCode, "handleEvent", new HelloRequest(msg))
               : jsClient.execute(sourceCode, "handleEvent", dnpContextRx, new HelloRequest(msg));
    }

    private JavaScriptClientRx createJavaScriptClient() {
        DnpContextBuilder builder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(vertx)
                .withModuleContext(buildModuleContext())
                .withLogger(contextLogger);
        return new JavaScriptClientRxImpl(builder);
    }
}