package com.tracelink.dnp.sdk.context.js.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.js.rx.JavaScriptClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.js.JsLanguageProvider;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.eventbus.Message;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({JsLanguageProvider.class})
@Ignore     // TODO Fix https://tracelink.jira.com/browse/TL-3133 and remove @Ignore
public class JavaScriptClientRxImplTest extends JsTestBase {

    private final String handler = Try.of(() ->
            Files.readString(Paths.get("src/test/resources/js/entity/asyncExecute.js"))).get();
    private final String handlerWithContext =
            ResourceUtils.loadResource("/js/context/js/rx/javaScriptClientRxImplTest.js", getClass());
    private final String handlerFuncName = "handleEvent";
    private final String errorMsg = "Expected error";
    private final String conversionJs = "async function handleEvent(context, event) {\n" +
            "    console.log('***** Hello from handleEvent: ' + event);\n" +
            "    const jsonObject = {\n" +
            "        'stringValue': \"TEST\",\n" +
            "        'intValue': 160,\n" +
            "        'longValue': 1603245024456,\n" +
            "        'floatValue': 16.02,\n" +
            "        'doubleValue': 1603245.024456,\n" +
            "        'booleanValue': true," +
            "    };\n" +
            "    console.log(`Sleeping for ${event.sleepTime}`);\n" +
            "    await new Promise(resolve => setTimeout(resolve, event.sleepTime));\n" +
            //stringifying and object created from JS
            "    console.log('***** jsonObject: ' + jsonObject);\n" +
            "    const jsonObjectAsString = JSON.stringify(jsonObject);\n     " +
            "    console.log('***** jsonObjectAsString : ' + jsonObjectAsString);\n" +
            //stringifying and object created from Java and passed to the JS as a ProxyObject
            "    const payload = JSON.stringify(event);\n" +
            "    console.log('***** Stringify response: ' + payload);\n" +
            "    const parsedPayload = JSON.parse(payload);" +
            "    console.log('***** Parsed response: ' + parsedPayload);\n" +
            "    return parsedPayload;\n" +
            "}";
    private final String conversionJsFunctionName = "handleEvent";

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        ModuleCollection.addItems(moduleContext, new JavaScriptClientSourceCache());
        setupLanguageProviderMock(true);
    }

    @Test(timeout = TIMEOUT)
    public void executeSuccess() {
        String msg = uuid();
        Single<String> execute = execute(msg, handler, null);
        execute.flatMap(res -> Json.decodeValue(res, Map.class).toSingle())
                .map(map -> map.get("message"))
                .test()
                .awaitCount(1)
                .assertValue(val -> val.equals("asyncExec-" + msg));
    }

    @Test(timeout = TIMEOUT)
    public void executeFail() {
        String msg = "fail";
        Single<String> execute = execute(msg, handler, null);
        execute.test()
                .awaitCount(1)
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
                .awaitCount(1)
                .assertValue(val -> val.equals("handleEvent-" + msg + dnpContext.log().getLicensePlate()));
    }

    @Test(timeout = TIMEOUT)
    public void executeWithContextFail() {
        mockEventBus(true);

        String msg = "fail";
        Single<String> execute = execute(msg, handlerWithContext, dnpContext);
        execute.test()
                .awaitCount(1)
                .assertError(throwable -> throwable instanceof BadRequestException)
                .assertError(throwable -> throwable.getMessage().equals(msg));
    }

    @Test(timeout = TIMEOUT)
    public void executeWithContextReject() {
        mockEventBus(true);

        String msg = "reject";
        Single<String> execute = execute(msg, handlerWithContext, dnpContext);
        execute.test()
                .awaitCount(1)
                .assertError(throwable -> throwable instanceof BadRequestException)
                .assertError(throwable -> throwable.getMessage().equals(errorMsg));
    }

    @Test(timeout = TIMEOUT)
    public void executeWithContextTimeout() {
        mockEventBus(false);

        String msg = "sleep";
        int sleepTime = 3000;

        JavaScriptClientRx jsClient = createJavaScriptClient();
        Single<String> execute = jsClient.execute(sleepTime / 2,
                TimeUnit.MILLISECONDS,
                handlerWithContext,
                handlerFuncName,
                dnpContext,
                new HelloRequest(msg, sleepTime));

        execute.doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertError(TimeoutException.class)
                .assertError(ex -> ex.getMessage().contains("Timeout executing"));
    }

    @Test(timeout = TIMEOUT)
    public void executeWithContextExternalTimeout() {
        mockEventBus(false);

        String msg = "sleep";
        int sleepTime = 3000;

        Single<String> execute = execute(msg, sleepTime, handlerWithContext, dnpContext);
        execute.timeout(sleepTime / 2, TimeUnit.MILLISECONDS)
                .test()
                .awaitCount(1)
                .assertError(TimeoutException.class);
    }

    @Test(timeout = TIMEOUT)
    public void testJavaToJsToJavaConversionTypes() {
        Map<String, Object> event = generateConversionData();
        JavaScriptClientRx jsClient = createJavaScriptClient();
        jsClient.execute(conversionJs, conversionJsFunctionName, dnpContext, event)
                .doOnError(Throwable::printStackTrace)
                .doOnSuccess(res -> verifyConversionSuccess(event, res))
                .test()
                .awaitCount(1)
                .assertNoErrors()
                // verify if JSON.parse gets serialized properly for long and float values.
                .assertValue(res -> res.contains("1603245024456")
                        //testing if the float value was converted properly and does not have extra precision digits.
                        && res.contains(":16.02,"));
    }

    @Test
    public void testLoadSourceCode() {
        JavaScriptClientRx jsClient = createJavaScriptClient();
        String cacheId = jsClient.cacheSourceCode(uuid(), conversionJs, conversionJsFunctionName);
        assertThat(cacheId, is(not(blankOrNullString())));

        String newId = jsClient.cacheSourceCode(cacheId, conversionJs, conversionJsFunctionName);
        assertThat(newId, is(cacheId));

        JavaScriptClientSourceCache cache = ModuleCollection.getItem(moduleContext, JavaScriptClientSourceCache.class);
        assertThat(cache.cacheSize(), is(1));
    }

    @Test
    public void testExecuteFromCache() {
        JavaScriptClientRx jsClient = createJavaScriptClient();
        String cacheId = jsClient.cacheSourceCode(uuid(), conversionJs, conversionJsFunctionName);
        assertThat(cacheId, is(not(blankOrNullString())));

        Map<String, Object> event = generateConversionData();
        jsClient.executeFromCache(cacheId, dnpContext, event)
                .doOnError(Throwable::printStackTrace)
                .doOnSuccess(res -> verifyConversionSuccess(event, res))
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testExecuteFromCacheWithTimeout() {
        JavaScriptClientRx jsClient = createJavaScriptClient();
        String cacheId = jsClient.cacheSourceCode(uuid(), conversionJs, conversionJsFunctionName);
        assertThat(cacheId, is(not(blankOrNullString())));

        long sleepTime = 3000;
        Map<String, Object> event = generateConversionData();
        event.put("sleepTime", sleepTime);
        jsClient.executeFromCache(sleepTime / 2, TimeUnit.MILLISECONDS, cacheId, dnpContext, event)
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertError(TimeoutException.class)
                .assertError(ex -> ex.getMessage().contains("Timeout executing"));
    }

    @Test
    public void testExecuteFromCacheMissing() {
        String cacheId = uuid();
        Map<String, Object> event = generateConversionData();

        JavaScriptClientRx jsClient = createJavaScriptClient();
        jsClient.executeFromCache(cacheId, dnpContext, event)
                .test()
                .awaitCount(1)
                .assertError(NoSuchElementException.class);
    }

    @Test
    public void testExecuteRepeat() {
        Map<String, Object> event = generateConversionData();

        JavaScriptClientRx jsClient = createJavaScriptClient();
        jsClient.execute(conversionJs, conversionJsFunctionName, dnpContext, event)
                .doOnError(Throwable::printStackTrace)
                .doOnSuccess(res -> verifyConversionSuccess(event, res))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Execute the same source code again
        jsClient.execute(conversionJs, conversionJsFunctionName, dnpContext, event)
                .doOnError(Throwable::printStackTrace)
                .doOnSuccess(res -> verifyConversionSuccess(event, res))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // execute() method does not cache
        JavaScriptClientSourceCache cache = ModuleCollection.getItem(moduleContext, JavaScriptClientSourceCache.class);
        assertThat(cache.cacheSize(), is(0));
    }

    @Test
    public void testIsCachedAndRemove() {
        JavaScriptClientRx jsClient = createJavaScriptClient();
        String cacheId = jsClient.cacheSourceCode(uuid(), handler, handlerFuncName);
        assertThat(jsClient.isCached(cacheId), is(true));

        jsClient.removeFromCache(cacheId);
        assertThat(jsClient.isCached(cacheId), is(false));
    }

    @Test
    public void testCacheSourceCodeInvalidInputs() {
        JavaScriptClientRx jsClient = createJavaScriptClient();
        try {
            jsClient.cacheSourceCode(null, handler, handlerFuncName);
        } catch (Exception e) {
            assertTrue(e instanceof IllegalArgumentException);
        }
        try {
            jsClient.cacheSourceCode(uuid(), null, handlerFuncName);
        } catch (Exception e) {
            assertTrue(e instanceof IllegalArgumentException);
        }
        try {
            jsClient.cacheSourceCode(uuid(), handler, null);
        } catch (Exception e) {
            assertTrue(e instanceof IllegalArgumentException);
        }

    }

    @Test
    public void testExecuteFromCacheInvalidInputs() {
        JavaScriptClientRx jsClient = createJavaScriptClient();
        try {
            jsClient.executeFromCache(0L, TimeUnit.MILLISECONDS, null, "test");
        } catch (Exception e) {
            assertTrue(e instanceof IllegalArgumentException);
        }
        try {
            jsClient.executeFromCache(0L, TimeUnit.MILLISECONDS, "test", null);
        } catch (Exception e) {
            assertTrue(e instanceof IllegalArgumentException);
        }
    }

    @Test
    public void testExecuteInvalidInputs() {
        JavaScriptClientRx jsClient = createJavaScriptClient();
        try {
            jsClient.execute(0L, TimeUnit.MILLISECONDS, null, "test", "test");
        } catch (Exception e) {
            assertTrue(e instanceof IllegalArgumentException);
        }
        try {
            jsClient.execute(0L, TimeUnit.MILLISECONDS, "test", null, "test");
        } catch (Exception e) {
            assertTrue(e instanceof IllegalArgumentException);
        }
        try {
            jsClient.execute(0L, TimeUnit.MILLISECONDS, "test", "test", null);
        } catch (Exception e) {
            assertTrue(e instanceof IllegalArgumentException);
        }
    }

    private Single<String> execute(String msg, String sourceCode, DnpContextRx dnpContextRx) {
        return execute(msg, 0, sourceCode, dnpContextRx);
    }

    private Single<String> execute(String msg, int val, String sourceCode, DnpContextRx dnpContextRx) {
        JavaScriptClientRx jsClient = createJavaScriptClient();
        return Objects.isNull(dnpContextRx)
                ? jsClient.execute(sourceCode, handlerFuncName, new HelloRequest(msg, val))
                : jsClient.execute(sourceCode, handlerFuncName, dnpContextRx, new HelloRequest(msg, val));
    }

    private JavaScriptClientRx createJavaScriptClient() {
        DnpContextBuilder builder = fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
        return new JavaScriptClientRxImpl(builder, (DnpContextRx) builder.buildRx().blockingGet());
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

    private Map<String, Object> generateConversionData() {
        Instant now = Instant.now();
        Map<String, Object> eventInnerObject = Map.of(
                "stringValue", "DYNAMIC",
                "intValue", 160,
                "longValue", 1603245024456L,
                "floatValue", 16.02f,
                "doubleValue", 1603245.024456,
                "booleanValue", true,
                "instantValue", now,
                "sleepTime", 1
        );

        Map<String, Object> event = Maps.newHashMap(eventInnerObject);
        event.put("innerObjectValue", eventInnerObject);
        return event;
    }

    @SuppressWarnings("unchecked")
    private void verifyConversionSuccess(Map<String, Object> event, String res) {
        Map<String, Object> eventInnerObject = (Map<String, Object>) event.get("innerObjectValue");

        JsonObject jsonObject = JsonObject.fromJson(res).get();
        assertThat(jsonObject.getString("stringValue"), is(event.get("stringValue")));
        assertThat(jsonObject.getInteger("intValue"), is(event.get("intValue")));
        assertThat(jsonObject.getLong("longValue"), is(event.get("longValue")));
        assertThat(jsonObject.getFloat("floatValue"), is(event.get("floatValue")));
        assertThat(jsonObject.getDouble("doubleValue"), is(event.get("doubleValue")));
        assertThat(jsonObject.getBoolean("booleanValue"), is(event.get("booleanValue")));
        assertThat(jsonObject.getInstant("instantValue"), is(event.get("instantValue")));

        JsonObject jsonInnerObject = jsonObject.getJsonObject("innerObjectValue");
        assertThat(jsonInnerObject.getString("stringValue"), is(eventInnerObject.get("stringValue")));
        assertThat(jsonInnerObject.getInteger("intValue"), is(eventInnerObject.get("intValue")));
        assertThat(jsonInnerObject.getLong("longValue"), is(eventInnerObject.get("longValue")));
        assertThat(jsonInnerObject.getFloat("floatValue"), is(eventInnerObject.get("floatValue")));
        assertThat(jsonInnerObject.getDouble("doubleValue"), is(eventInnerObject.get("doubleValue")));
        assertThat(jsonInnerObject.getBoolean("booleanValue"), is(eventInnerObject.get("booleanValue")));
        assertThat(jsonInnerObject.getInstant("instantValue"), is(eventInnerObject.get("instantValue")));
    }

    private void setupLanguageProviderMock(boolean isUseNew) {
        PowerMockito.mockStatic(JsLanguageProvider.class);
        PowerMockito.when(JsLanguageProvider.isUseNewJavaScript(any(DnpContextRx.class))).thenReturn(isUseNew);
    }
}