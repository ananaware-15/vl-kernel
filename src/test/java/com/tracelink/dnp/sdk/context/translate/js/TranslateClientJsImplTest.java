package com.tracelink.dnp.sdk.context.translate.js;

import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.translate.TranslateClientImpl;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.mockito.Spy;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Map;
import java.util.function.Consumer;

import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({RedisClientHolder.class})
public class TranslateClientJsImplTest extends JsTestBase {
    private static final String scriptLocation = "src/test/resources/js/context/translate/TranslateInEventHandler.js";
    public TranslateClientJsImplTest() {
        super(scriptLocation);
    }
    @Spy
    TranslateClientImpl translateClient;

    @Before
    public void beforeEach()
            throws Exception {
        super.beforeEach();
        PowerMockito.mockStatic(RedisClientHolder.class);
        PowerMockito.when(RedisClientHolder.getInstance(vertx))
                .thenReturn(redisClient);
//        translateClient = (TranslateClientImpl) Mockito.spy(dnpContext.translate());
//        Whitebox.setInternalState(translateClient, "redisClient", redisClient);
    }

    @Test
    public void testBasicTranslateOperations() {
        String k1 = "i8n.apt.hello.i8n";
        String k2 = "i8n.apt.bye.i8n";
        String v1 = "hello apt";
        String v2 = "buye apt";
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of("xyz.foo." + k1 + ".en-US", v1, "xyz.foo." + k2 + ".en-US", v2));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);
        System.out.println(dnpContextJs.translate().translate("dd"));

        final String funcName = "testBasicTranslateOperations";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess((Consumer<JsonObject>) System.out::println)
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();
    }

    private Single<String> asyncExecute(HelloRequest request, JsTestEntity jsTestEntity) {
        String event = Json.encode(request).orElse("");
        return jsTestEntity.asyncExecute(event);
    }

}
