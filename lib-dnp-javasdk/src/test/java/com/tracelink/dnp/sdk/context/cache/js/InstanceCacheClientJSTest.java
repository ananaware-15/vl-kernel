package com.tracelink.dnp.sdk.context.cache.js;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.mockito.Spy;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static com.tracelink.dnp.sdk.context.cache.MockTlDBCalls.mockTldbGetOneCall;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.fail;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class InstanceCacheClientJSTest extends JsTestBase {
    private static final String scriptLocation = "src/test/resources/js/context/cache/cacheInEventHandlerTest.js";
    private TLDBClientRx tldbClient;

    @Spy
    private DnpContextRx contextSpy;

    public InstanceCacheClientJSTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        contextSpy = Mockito.spy(dnpContext);
        tldbClient = PowerMockito.mock(TLDBClientRx.class);
        var worldview = PowerMockito.mock(WorldviewClientRx.class);
        PowerMockito.when(worldview.tldb()).thenReturn(tldbClient);
        PowerMockito.when(contextSpy.worldview()).thenReturn(worldview);
    }

    @After
    public void afterEach() {
        // Intentionally left blank
    }

    @Test
    public void testBasicCacheOperations() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testBasicCacheOperations";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .flatMap(res -> JsonObject.fromJson(res)
                        .toSingle()
                        .doOnSuccess(json -> {
                            // Check first snapshot of cache with multiple values populated
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            assertThat(firstCacheSnapshot.getInteger("size"), is(5));
                            JsonObject firstValues = firstCacheSnapshot.getJsonObject("values");
                            assertThat(firstValues.getString("hello-world:v1"), is("abc"));
                            assertThat(firstValues.getString("good-morning:v1"), is("xyz"));
                            assertThat(firstValues.getFloat("number"), is(5.0F));
                            assertThat(firstValues.getBoolean("boolean"), is(true));
                            JsonObject objectTest = firstValues.getJsonObject("object");
                            assertThat(objectTest.getString("foo"), is("bar"));
                            assertThat(objectTest.getBoolean("bool"), is(false));

                            // Check second snapshot of cache with one value removed
                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            assertThat(secondCacheSnapshot.getInteger("size"), is(4));
                            JsonObject secondValues = secondCacheSnapshot.getJsonObject("values");
                            assertThat(secondValues.getString("hello-world:v1"), is("abc"));
                            assertThat(secondValues.getString("good-morning:v1"), is(emptyOrNullString()));
                            assertThat(json.getInteger("endingSize"), is(0));
                        })
                        .doOnError(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testBatchCacheOperations() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testBatchCacheOperations";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .flatMap(res -> JsonObject.fromJson(res)
                        .toSingle()
                        .doOnSuccess(json -> {
                            // Check first snapshot of cache with multiple values populated
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            assertThat(firstCacheSnapshot.getInteger("size"), is(6));
                            JsonObject firstValues = firstCacheSnapshot.getJsonObject("values");
                            assertThat(firstValues.getString("hello-world:v1"), is("abc"));
                            assertThat(firstValues.getString("good-morning:v1"), is("xyz"));
                            assertThat(firstValues.getString("goodbye:v1"), is("zyx"));
                            assertThat(firstValues.getFloat("number"), is(5.0F));
                            assertThat(firstValues.getBoolean("boolean"), is(true));
                            JsonObject objectTest = firstValues.getJsonObject("object");
                            assertThat(objectTest.getString("foo"), is("bar"));
                            assertThat(objectTest.getBoolean("bool"), is(false));

                            // Check second snapshot of cache with values removed
                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            assertThat(secondCacheSnapshot.getInteger("size"), is(4));
                            JsonObject secondValues = secondCacheSnapshot.getJsonObject("values");
                            assertThat(secondValues.getString("hello-world:v1"), is("abc"));
                            assertThat(secondValues.getString("good-morning:v1"), is(emptyOrNullString()));
                            assertThat(secondValues.getString("goodbye:v1"), is(emptyOrNullString()));
                            assertThat(json.getInteger("endingSize"), is(0));
                        })
                        .doOnError(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testCreateCacheWithParameters() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testCreateCacheWithParameters";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .flatMap(res -> JsonObject.fromJson(res)
                        .toSingle()
                        .doOnSuccess(json -> {
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            assertThat(firstCacheSnapshot.getInteger("size"), is(1));
                            assertThat(firstCacheSnapshot.getString("values"), is("v1"));

                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            assertThat(secondCacheSnapshot.getInteger("size"), is(0));
                            assertNull(secondCacheSnapshot.getString("values"));

                            JsonObject thirdCacheSnapshot = json.getJsonObject("third");
                            assertThat(thirdCacheSnapshot.getInteger("size"), is(1));
                            assertThat(thirdCacheSnapshot.getString("values"), is("v3"));

                            JsonObject fourthCacheSnapshot = json.getJsonObject("fourth");
                            assertThat(fourthCacheSnapshot.getInteger("size"), is(1));
                            assertNull(fourthCacheSnapshot.getString("values"));
                            assertThat(json.getInteger("endingSize"), is(0));
                        })
                        .doOnError(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testCreateCacheWithLoadFunction() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testCreateCacheWithLoadFunction";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .flatMap(res -> JsonObject.fromJson(res)
                        .toSingle()
                        .doOnSuccess(json -> {
                            // Check first snapshot of cache with multiple values populated
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            assertThat(firstCacheSnapshot.getInteger("size"), is(1));
                            assertThat(firstCacheSnapshot.getString("values"),
                                    is("1 hello-world:v1 Do Some Expensive operation"));

                            // Check second snapshot of cache
                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            assertThat(secondCacheSnapshot.getInteger("size"), is(4));
                            JsonObject secondValues = secondCacheSnapshot.getJsonObject("values");
                            assertThat(secondValues.getString("hello-world:v2"),
                                    is("2 hello-world:v2 Do Some Expensive operation"));
                            assertThat(secondValues.getInteger("1"), is(2));
                            assertEquals(secondValues.getJsonObject("abc"), new JsonObject().put("id", true));
                            assertEquals(secondValues.getJsonObject("object"), new JsonObject().put("a", 3));
                            assertThat(json.getInteger("endingSize"), is(0));
                        })
                        .doOnError(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testCreateCacheWithLoadFunctionAndParameters() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testCreateCacheWithLoadFunctionAndParameters";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .flatMap(res -> JsonObject.fromJson(res)
                        .toSingle()
                        .doOnSuccess(json -> {
                            System.out.println("js response: " + json);
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            assertThat(firstCacheSnapshot.getInteger("size"), is(1));
                            assertThat(firstCacheSnapshot.getString("values"),
                                    is("1 hello-world:v1 Do Some Expensive operation"));

                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            assertThat(secondCacheSnapshot.getInteger("size"), is(1));
                            assertThat(secondCacheSnapshot.getString("values"),
                                    is("1 hello-world:v2 Do Some Expensive operation"));

                            JsonObject thirdCacheSnapshot = json.getJsonObject("third");
                            assertThat(thirdCacheSnapshot.getInteger("size"), is(1));
                            assertThat(thirdCacheSnapshot.getString("values"),
                                    is("1 hello Do Some Expensive operation"));

                            JsonObject fourthCacheSnapshot = json.getJsonObject("fourth");
                            assertThat(fourthCacheSnapshot.getInteger("size"), is(1));
                            assertThat(fourthCacheSnapshot.getString("values"),
                                    is("1 hellov2 Do Some Expensive operation"));

                            JsonObject fifthCacheSnapshot = json.getJsonObject("fifth");
                            assertThat(fifthCacheSnapshot.getInteger("size"), is(2));
                            assertThat(fifthCacheSnapshot.getString("values"), is("v3"));

                            JsonObject sixthCacheSnapshot = json.getJsonObject("sixth");
                            assertThat(sixthCacheSnapshot.getInteger("size"), is(2));
                            assertThat(sixthCacheSnapshot.getString("values"),
                                    is("1 hellov2 Do Some Expensive operation"));
                            assertThat(json.getInteger("endingSize"), is(0));
                        })
                        .doOnError(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testCacheOperationsWithComplexType() throws Throwable {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testCacheOperationsWithComplexType";
        JsTestEntity jsEntity = createEntity(new DnpContextJs(contextSpy, moduleContext), funcName);

        mockTldbGetOneCall(tldbClient).orElseThrow(ex -> ex);

        asyncExecute(request, jsEntity)
                .flatMap(res -> JsonObject.fromJson(res)
                        .toSingle()
                        .doOnSuccess(json -> {
                            System.out.println("js response: " + json);
                            // Check snapshot of cache
                            JsonObject cacheSnapshot = json.getJsonObject("first");
                            assertThat(cacheSnapshot.getInteger("size"), is(5));

                            JsonObject values = cacheSnapshot.getJsonObject("values");
                            JsonObject differentComplexValue1 = new JsonObject().put("attributes",
                                    new JsonObject().put("messageId", "xyz").put("message", "hi"));
                            JsonObject differentComplexValue2 = new JsonObject().put("attributes",
                                    new JsonObject().put("messageId", "zyx").put("message", "sup"));

                            JsonObject wvReadResult = values.getJsonObject("abc");
                            assertNotNull(wvReadResult);
                            assertThat(wvReadResult.getJsonArray("documents").size(), is(1));
                            assertThat(wvReadResult.getJsonArray("facets").size(), is(1));
                            assertThat(wvReadResult.getString("pagingInfo"), is("pagingInfo"));
                            assertThat(wvReadResult.getInteger("dbTxId"), is(100));

                            assertEquals(differentComplexValue1, values.getJsonObject("def"));
                            assertEquals(differentComplexValue2, values.getJsonObject("10"));
                            assertThat(values.getInteger("ghi"), is(100));
                            assertThat(values.getString("{id: 1}"), is("apt"));
                            assertThat(json.getInteger("endingSize"), is(0));
                        })
                        .doOnError(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }


    @Test
    public void testCreateCacheForWriteExpiry() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testCreateCacheForWriteExpiry";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .flatMap(res -> JsonObject.fromJson(res)
                        .toSingle()
                        .doOnSuccess(json -> {
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            assertThat(firstCacheSnapshot.getInteger("size"), is(1));
                            assertThat(firstCacheSnapshot.getString("values"), is("v1"));

                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            assertThat(secondCacheSnapshot.getInteger("size"), is(2));
                            assertThat(secondCacheSnapshot.getString("values"), is("v2"));

                            JsonObject thirdCacheSnapshot = json.getJsonObject("third");
                            assertThat(thirdCacheSnapshot.getInteger("size"), is(0));
                            assertNull(thirdCacheSnapshot.getString("values"));

                            JsonObject fourthCacheSnapshot = json.getJsonObject("fourth");
                            assertThat(fourthCacheSnapshot.getInteger("size"), is(1));
                            assertThat(fourthCacheSnapshot.getString("values"), is("v3"));
                            assertThat(json.getInteger("endingSize"), is(0));
                        })
                        .doOnError(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testCreateCacheForAccessExpiry() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testCreateCacheForAccessExpiry";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .flatMap(res -> JsonObject.fromJson(res)
                        .toSingle()
                        .doOnSuccess(json -> {
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            assertThat(firstCacheSnapshot.getInteger("size"), is(1));
                            assertThat(firstCacheSnapshot.getString("values"), is("v1"));

                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            assertThat(secondCacheSnapshot.getInteger("size"), is(2));
                            assertThat(secondCacheSnapshot.getString("values"), is("v2"));

                            JsonObject thirdCacheSnapshot = json.getJsonObject("third");
                            assertThat(thirdCacheSnapshot.getInteger("size"), is(1));
                            assertNull(thirdCacheSnapshot.getString("values"));

                            JsonObject fourthCacheSnapshot = json.getJsonObject("fourth");
                            assertThat(fourthCacheSnapshot.getInteger("size"), is(2));
                            assertThat(fourthCacheSnapshot.getString("values"), is("v2"));
                            assertThat(json.getInteger("endingSize"), is(0));
                        })
                        .doOnError(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testCreateWriteExpiryCacheWithLoadFunctionAndParameters() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testCreateWriteExpiryCacheWithLoadFunctionAndParameters";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .flatMap(res -> JsonObject.fromJson(res)
                        .toSingle()
                        .doOnSuccess(json -> {
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            assertThat(firstCacheSnapshot.getInteger("size"), is(2));
                            assertThat(firstCacheSnapshot.getString("values"),
                                    is("1 hello-world:v1 Do Some operation"));

                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            assertThat(secondCacheSnapshot.getInteger("size"), is(1));
                            assertThat(secondCacheSnapshot.getString("values"),
                                    is("1 hello-world:v2 Do Some operation"));

                            JsonObject thirdCacheSnapshot = json.getJsonObject("third");
                            assertThat(thirdCacheSnapshot.getInteger("size"), is(2));
                            assertThat(thirdCacheSnapshot.getString("values"),
                                    is("1 hello Do Some operation"));

                            JsonObject fourthCacheSnapshot = json.getJsonObject("fourth");
                            assertThat(fourthCacheSnapshot.getInteger("size"), is(2));
                            assertThat(fourthCacheSnapshot.getString("values"),
                                    is("v2"));

                            assertThat(json.getInteger("endingSize"), is(0));
                        })
                        .doOnError(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testShouldNotCreateCacheForInvalidPolicy() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testShouldNotCreateCacheForInvalidPolicy";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .test()
                .awaitCount(1)
                .assertErrorMessage("Invalid CacheExpirationPolicy 'INVALID_CACHE_EXPIRATION_POLICY', "
                        + "expecting one of [NO_EXPIRY, TIME_AFTER_LAST_ACCESS, TIME_AFTER_LAST_WRITE]");
    }

    @Test
    public void testCacheLoaderFromDifferentInvocation() {
        final String message = "MyKey";
        HelloRequest request = new HelloRequest(message);

        // Create the cache
        String funcName = "testCacheLoaderFromDifferentInvocationCreateCache";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .flatMap(res -> JsonObject.fromJson(res)
                        .toSingle()
                        .doOnSuccess(json -> assertThat(json.getInteger("size"), is(0))))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Get values from the cache
        funcName = "testCacheLoaderFromDifferentInvocationUseCache";
        jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .flatMap(res -> JsonObject.fromJson(res)
                        .toSingle()
                        .doOnSuccess(json -> {
                            assertThat(json.getString("val1"), is("ValueFor:" + message));
                            assertThat(json.getString("val2"), is("Updated-ValueFor:" + message));
                            assertThat(json.getString("val3"), is("Updated-ValueFor:" + message));
                        }))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger).info(msgCaptor.capture());
        assertThat(msgCaptor.getValue(), is("** Loading cache value for key: " + message));
    }

    private Single<String> asyncExecute(HelloRequest request, JsTestEntity jsTestEntity) {
        String event = Json.encode(request).orElse("");
        return jsTestEntity.asyncExecute(event);
    }
}