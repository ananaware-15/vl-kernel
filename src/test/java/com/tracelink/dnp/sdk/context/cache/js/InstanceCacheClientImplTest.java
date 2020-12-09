package com.tracelink.dnp.sdk.context.cache.js;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.cache.InstanceCacheClientImpl;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.elasticsearch.mock.orig.Mockito;
import org.hamcrest.Matchers;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class InstanceCacheClientImplTest extends JsTestBase {
    private static final String scriptLocation = "src/test/resources/js/context/cache/cacheInEventHandlerTest.js";

    public InstanceCacheClientImplTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
    }

    @Test
    public void testBasicCacheOperations() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testBasicCacheOperations";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(json -> {
                            // Check first snapshot of cache with multiple values populated
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            assertThat(firstCacheSnapshot.getInteger("size"), is(2));
                            JsonObject firstValues = firstCacheSnapshot.getJsonObject("values");
                            assertThat(firstValues.getString("hello-world:v1"), is("abc"));
                            assertThat(firstValues.getString("good-morning:v1"), is("xyz"));

                            // Check second snapshot of cache with one value removed
                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            assertThat(secondCacheSnapshot.getInteger("size"), is(1));
                            JsonObject secondValues = secondCacheSnapshot.getJsonObject("values");
                            assertThat(secondValues.getString("hello-world:v1"), is("abc"));
                            assertThat(secondValues.getString("good-morning:v1"), is(emptyOrNullString()));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testBatchCacheOperations() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testBatchCacheOperations";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(json -> {
                            // Check first snapshot of cache with multiple values populated
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            assertThat(firstCacheSnapshot.getInteger("size"), is(3));
                            JsonObject firstValues = firstCacheSnapshot.getJsonObject("values");
                            assertThat(firstValues.getString("hello-world:v1"), is("abc"));
                            assertThat(firstValues.getString("good-morning:v1"), is("xyz"));
                            assertThat(firstValues.getString("goodbye:v1"), is("zyx"));

                            // Check second snapshot of cache with values removed
                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            assertThat(secondCacheSnapshot.getInteger("size"), is(1));
                            JsonObject secondValues = secondCacheSnapshot.getJsonObject("values");
                            assertThat(secondValues.getString("hello-world:v1"), is("abc"));
                            assertThat(secondValues.getString("good-morning:v1"), is(emptyOrNullString()));
                            assertThat(secondValues.getString("goodbye:v1"), is(emptyOrNullString()));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testCreateCacheWithParameters() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testCreateCacheWithParameters";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(json -> {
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
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();

    }

    @Test
    public void testCreateCacheWithLoadFunction() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testCreateCacheWithLoadFunction";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(json -> {
                            // Check first snapshot of cache with multiple values populated
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            System.out.println(firstCacheSnapshot);
                            JsonObject firstValues = firstCacheSnapshot.getJsonObject("values");
                            System.out.println(firstValues);

                            // Check second snapshot of cache with values removed
                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            System.out.println(secondCacheSnapshot);
                            JsonObject secondValues = secondCacheSnapshot.getJsonObject("values");
                            System.out.println(secondValues);
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();
    }

    private Single<String> asyncExecute(HelloRequest request, JsTestEntity jsTestEntity) {
        String event = Json.encode(request).orElse("");
        return jsTestEntity.asyncExecute(event);
    }

    @Test
    public void testMe() {
        InstanceCacheClientImpl cacheClient = new InstanceCacheClientImpl(moduleContext);
        Function<String, String> fn = param -> param + "From the other side";
        cacheClient.createCache(fn);
        System.out.println(cacheClient.getCache().get("12"));
        System.out.println(cacheClient.getCache().size());
    }

}