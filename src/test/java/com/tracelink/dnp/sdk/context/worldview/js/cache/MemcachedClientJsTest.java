package com.tracelink.dnp.sdk.context.worldview.js.cache;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class MemcachedClientJsTest extends JsTestBase {
    private static final String scriptLocation = "src/test/resources/js/context/worldview/cache/memcachedClientJsTest.js";

    private MemcachedClientRx memcachedClientRx;
    private JsTestEntity jsEntity;

    public MemcachedClientJsTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        memcachedClientRx = PowerMockito.mock(MemcachedClientRx.class);

        WorldviewClientRx worldviewClientRx = PowerMockito.mock(WorldviewClientRx.class);
        PowerMockito.when(worldviewClientRx.memcached()).thenReturn(memcachedClientRx);

        DnpContextRx contextSpy = Mockito.spy(dnpContext);
        PowerMockito.when(contextSpy.worldview()).thenReturn(worldviewClientRx);

        jsEntity = createEntity(new DnpContextJs(contextSpy, moduleContext));
    }

    @Test
    public void getValueTest() {
        String testSuccessKey = "keySuccess";
        String testSuccessValue = "value";

        String testErrorKey = "keyError";
        String testErrorMessage = "Key error failure";
        RuntimeException testErrorException = new RuntimeException(testErrorMessage);

        PowerMockito.when(memcachedClientRx.get(testSuccessKey)).thenReturn(Single.just(testSuccessValue));
        PowerMockito.when(memcachedClientRx.get(testErrorKey)).thenReturn(Single.error(testErrorException));

        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        asyncExecute(request)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> result = Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    assertThat(result.get("cacheSuccess"), is(testSuccessValue));
                    assertThat(result.get("cacheError"), is(testErrorMessage));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void getValuesTest() {
        String testSuccessKey = "keySuccess";
        String testSuccessValue = "value";
        Set<String> testSuccessSet = new HashSet<>();
        testSuccessSet.add(testSuccessKey);

        Map<String, String> testSuccessValues = new HashMap<>();
        testSuccessValues.put(testSuccessKey, testSuccessValue);

        String testErrorKey = "keyError";
        String testErrorMessage = "Key error failure";
        RuntimeException testErrorException = new RuntimeException(testErrorMessage);

        Set<String> testErrorSet = new HashSet<>();
        testErrorSet.add(testErrorKey);

        PowerMockito.when(memcachedClientRx.get(testSuccessSet)).thenReturn(Single.just(testSuccessValues));
        PowerMockito.when(memcachedClientRx.get(testErrorSet)).thenReturn(Single.error(testErrorException));

        final String message = "getValues";
        HelloRequest request = new HelloRequest(message);

        asyncExecute(request)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> result = Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertNotNull(result.get("cacheSuccess"));

                    Map<String, Object> cacheSuccessResult = (Map<String, Object>) result.get("cacheSuccess");
                    assertNotNull(cacheSuccessResult.get(testSuccessKey));

                    String cacheSuccessResultValue = (String) cacheSuccessResult.get(testSuccessKey);
                    assertThat(cacheSuccessResultValue, is(testSuccessValue));

                    assertThat(result.get("cacheError"), is(testErrorMessage));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void setValueTest() {
        String testSuccessKey = "keySuccess";
        String testSuccessValue = "value";
        Boolean successSetOperationResult = true;

        String testErrorKey = "keyError";
        String testErrorValue = "keyErrorValue";
        String testErrorMessage = "Key error failure";
        RuntimeException testErrorException = new RuntimeException(testErrorMessage);

        try {
            PowerMockito.when(memcachedClientRx.set(testSuccessKey, 5, testSuccessValue)).thenReturn(Single.just(successSetOperationResult));
        } catch (BadRequestException e) {
            e.printStackTrace();
        }
        try {
            PowerMockito.when(memcachedClientRx.set(testErrorKey, 5, testErrorValue)).thenReturn(Single.error(testErrorException));
        } catch (BadRequestException e) {
            e.printStackTrace();
        }

        final String message = "setValue";
        HelloRequest request = new HelloRequest(message);

        asyncExecute(request)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> result = Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    assertThat(result.get("cacheSuccess"), is(successSetOperationResult));
                    assertThat(result.get("cacheError"), is(testErrorMessage));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void deleteValueTest() {
        String testSuccessKey = "keySuccess";
        String testSuccessValue = "value";

        String testErrorKey = "keyError";
        String testErrorMessage = "Key error failure";
        RuntimeException testErrorException = new RuntimeException(testErrorMessage);

        PowerMockito.when(memcachedClientRx.delete(testSuccessKey)).thenReturn(Completable
                .fromSingle(Single.just(testSuccessValue)));
        PowerMockito.when(memcachedClientRx.delete(testErrorKey)).thenReturn(Single.error(testErrorException).ignoreElement());

        final String message = "deleteValue";
        HelloRequest request = new HelloRequest(message);

        asyncExecute(request)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> result = Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    assertNull(result.get("cacheSuccess"));
                    assertThat(result.get("cacheError"), is(testErrorMessage));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void deleteValuesTest() {
        String testSuccessKey = "keySuccess";
        String testSuccessValue = "value";
        Set<String> testSuccessSet = new HashSet<>();
        testSuccessSet.add(testSuccessKey);

        String testErrorKey = "keyError";
        String testErrorMessage = "Key error failure";
        RuntimeException testErrorException = new RuntimeException(testErrorMessage);
        Set<String> testErrorSet = new HashSet<>();
        testErrorSet.add(testErrorKey);

        PowerMockito.when(memcachedClientRx.delete(testSuccessSet)).thenReturn(Completable
                .fromSingle(Single.just(testSuccessValue)));
        PowerMockito.when(memcachedClientRx.delete(testErrorSet)).thenReturn(Single.error(testErrorException).ignoreElement());

        final String message = "deleteValues";
        HelloRequest request = new HelloRequest(message);

        asyncExecute(request)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));

                    Map<String, Object> result = Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    assertNull(result.get("cacheSuccess"));
                    assertThat(result.get("cacheError"), is(testErrorMessage));
                })
                .test()
                .assertNoErrors();
    }

    private Single<String> asyncExecute(HelloRequest request) {
        String event = Json.encode(request).orElse("");
        return jsEntity.asyncExecute(event);
    }
}
