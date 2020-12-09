package com.tracelink.dnp.sdk.context.cache.js;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.cache.InstanceCacheClientImpl;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.utils.parser.Json;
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
    public void testCreateCacheAndReturnValue() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "handleEventGetCachedValue";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(x -> {

                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testCreateCacheAndBatchGetValues() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "handleEventBatchGetCachedValues";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> Json.decodeValue(res, Map.class)
                        .onSuccess(map -> {
                            assertThat(map.get("hello-world:v1"), Matchers.is("v1"));
                            assertThat(map.get("good-morning:v1"), Matchers.is("xyz"));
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
    }

}