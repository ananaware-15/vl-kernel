package com.tracelink.dnp.sdk.context.js.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.js.rx.JavaScriptClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.eventbus.Message;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class JavaScriptClientRxImplTest extends JsTestBase {

    private final String handler = Try.of(() ->
            Files.readString(Paths.get("src/test/resources/js/entity/asyncExecute.js"))).get();
    private final String handlerWithContext =
            ResourceUtils.loadResource("/js/context/js/rx/javaScriptClientRxImplTest.js", getClass());
    private final String errorMsg = "Expected error";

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
                .assertError(throwable -> throwable.getMessage().equals(msg));
    }

    @Test(timeout = TIMEOUT)
    public void executeWithContextSuccess() {
        mockEventBus(false);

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
        mockEventBus(true);

        String msg = "fail";
        Single<String> execute = execute(msg, handlerWithContext, dnpContext);
        execute.test()
                .assertError(throwable -> throwable instanceof BadRequestException)
                .assertError(throwable -> throwable.getMessage().equals(msg));
    }

    @Test(timeout = TIMEOUT)
    public void executeWithContextReject() {
        mockEventBus(true);

        String msg = "reject";
        Single<String> execute = execute(msg, handlerWithContext, dnpContext);
        execute.test()
                .assertError(throwable -> throwable instanceof BadRequestException)
                .assertError(throwable -> throwable.getMessage().equals(errorMsg));
    }

    @Test(timeout = TIMEOUT)
    public void testJavaToJsToJavaConversionTypes() {
        Instant now = Instant.now();
        Map<String, Object> eventInnerObject = Map.of(
                "stringValue", "DYNAMIC",
                "intValue", 160,
                "longValue", 1603245024456L,
                "floatValue", 16.02f,
                "doubleValue", 1603245.024456,
                "booleanValue", true,
                "instantValue", now
        );

        Map<String, Object> event = Maps.newHashMap(eventInnerObject);
        event.put("innerObjectValue", eventInnerObject);

        String codeToExecute = "function handleEvent(context, event) {\n" +
                "    console.log('***** Hello from handleEvent: ' + event);\n" +
                "    const jsonObject = {\n" +
                "        'stringValue': \"TEST\",\n" +
                "        'intValue': 160,\n" +
                "        'longValue': 1603245024456,\n" +
                "        'floatValue': 16.02,\n" +
                "        'doubleValue': 1603245.024456,\n" +
                "        'booleanValue': true," +
                "    };\n" +
                //stringifying and object created from JS
                "    const jsonObjectAsString = JSON.stringify(jsonObject);\n     " +
                "    console.log('***** jsonObjectAsString : ' + jsonObjectAsString);\n" +
                //stringifying and object created from Java and passed to the JS as a ProxyObject
                "    const payload = JSON.stringify(event);\n" +
                "    console.log('***** Stringify response: ' + payload);\n" +
                "    const parsedPayload = JSON.parse(payload);" +
                "    console.log('***** Parsed response: ' + parsedPayload);\n" +
                "    return parsedPayload;\n" +
                "}";
        JavaScriptClientRx jsClient = createJavaScriptClient();
        Single<String> execute = jsClient.execute(codeToExecute, "handleEvent", dnpContext, event);
        execute.doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors()
                .assertValue(res -> {
                    JsonObject jsonObject = JsonObject.fromJson(res).get();
                    JsonObject jsonInnerObject = jsonObject.getJsonObject("innerObjectValue");
                    return jsonObject.getString("stringValue").equals("DYNAMIC")
                            && jsonObject.getInteger("intValue").equals(160)
                            && jsonObject.getLong("longValue").equals(1603245024456L)
                            && jsonObject.getFloat("floatValue").equals(16.02f)
                            && jsonObject.getDouble("doubleValue").equals(1603245.024456)
                            && jsonObject.getBoolean("booleanValue").equals(true)
                            && jsonObject.getInstant("instantValue").equals(now)
                            //testing the inner object values
                            && jsonInnerObject.getString("stringValue").equals("DYNAMIC")
                            && jsonInnerObject.getInteger("intValue").equals(160)
                            && jsonInnerObject.getLong("longValue").equals(1603245024456L)
                            && jsonInnerObject.getFloat("floatValue").equals(16.02f)
                            && jsonInnerObject.getDouble("doubleValue").equals(1603245.024456)
                            && jsonInnerObject.getBoolean("booleanValue").equals(true)
                            && jsonInnerObject.getInstant("instantValue").equals(now);
                })
                // verify if JSON.parse gets serialized properly for long and float values.
                .assertValue(res -> res.contains("1603245024456")
                        //testing if the float value was converted properly and does not have extra precision digits.
                        && res.contains(":16.02,"));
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
                .withLogger(contextLogger)
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler);
        return new JavaScriptClientRxImpl(builder);
    }

    @SuppressWarnings("unchecked")
    private void mockEventBus(boolean isErr) {
        HeadersInternalResponseHeaderV2 header = createResponseHeader("foo").withIsErr(isErr);
        if (isErr) {
            header.withErrMsg(errorMsg).withExceptionName(BadRequestException.class.getSimpleName());
        }

        String headerStr = io.vertx.core.json.Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenAnswer(inv -> {
                    String address = inv.getArgument(0);
                    assertThat(address, is(header.getContext().getAppName() + ":" + header.getEventName()));

                    String reqJson = inv.getArgument(1);
                    Message<Object> response = PowerMockito.mock(Message.class);
                    PowerMockito.when(response.headers()).thenReturn(headerMap);
                    PowerMockito.when(response.body()).thenReturn(reqJson);
                    return Single.just(response);
                });
    }
}