package com.tracelink.dnp.sdk.context.cache;

import com.tracelink.dnp.api.context.cache.CacheExpirationPolicy;
import com.tracelink.dnp.api.context.cache.ContextCache;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.featureflags.FeatureFlags;
import com.tracelink.dnp.sdk.context.JavaTestBase;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.module.rx.DnpApplicationModuleHolderRx;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.context.cache.MockTlDBCalls.mockTldbGetOneCall;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.core.Is.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({FeatureFlags.class})
public class InstanceCacheClientImplTest extends JavaTestBase {

    private DnpApplicationModuleHolderRx appModule;
    private Disposable disposable;
    private final String key = "key1";
    private final String value = "val1";

    private final String tldbKey = "xyz";
    private final String tldbValue = "payload";

    private final Map<Object, Object> putIntoCache = Map.of("k1", "v1", "k2", "v2", "k3", "v3", "k4", "v4", "k5", "v5");


    @Spy
    private DnpContextRx contextSpy;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        contextSpy = Mockito.spy(dnpContext);
        TLDBClientRx tldbClient = PowerMockito.mock(TLDBClientRx.class);
        var worldview = PowerMockito.mock(WorldviewClientRx.class);
        PowerMockito.when(worldview.tldb()).thenReturn(tldbClient);
        PowerMockito.when(contextSpy.worldview()).thenReturn(worldview);
        try {
            mockTldbGetOneCall(tldbClient).orElseThrow(ex -> ex);
        } catch (Throwable throwable) {
            throwable.printStackTrace();
        }
    }

    @After
    public void afterEach() {
        Optional.ofNullable(disposable).ifPresent(Disposable::dispose);
    }

    @Test
    public void testBasicCacheOperations() {
        startApplicationModuleNormalCache();
        var helloReq = new HelloRequest();
        helloReq.setMessage("hi");
        new EventHandler().processEvent(contextSpy, helloReq)
                .map(x -> Json.decodeValue(x.getMessage(), TypeReferences.MAP_STRING_STRING).get())
                .doOnSuccess(map -> {
                    assertThat(map.size(), is(6));
                    assertThat(map.get(key), is(value));
                    assertFalse(map.containsKey(tldbKey));
                    Set<Map.Entry<Object, Object>> entries = putIntoCache.entrySet();
                    for (var e : entries) {
                        assertThat(map.get(String.valueOf(e.getKey())), is(e.getValue()));
                    }
                }).test().assertNoErrors().dispose();
    }

    @Test
    public void testLoadCacheOperations() {
        startApplicationModuleLoadingCache();
        var helloReq = new HelloRequest();
        helloReq.setMessage("hi");
        new EventHandler().processEvent(contextSpy, helloReq)
                .map(x -> Json.decodeValue(x.getMessage(), TypeReferences.MAP_STRING_STRING).get())
                .doOnSuccess(map -> {
                    assertThat(map.size(), is(7));
                    assertThat(map.get(key), is(value));
                    assertTrue(map.containsKey(tldbKey));
                    assertThat(map.get(tldbKey), is(tldbValue));
                    Set<Map.Entry<Object, Object>> entries = putIntoCache.entrySet();
                    for (var e : entries) {
                        assertThat(map.get(String.valueOf(e.getKey())), is(e.getValue()));
                    }

                }).test().assertNoErrors().dispose();
    }

    @Test
    public void testLoadCacheOperationsWithParameters() {
        startApplicationModuleParameterLoadingCache();
        var helloReq = new HelloRequest();
        helloReq.setMessage("hi");
        new EventHandler().processEvent(contextSpy, helloReq)
                .map(x -> Json.decodeValue(x.getMessage(), TypeReferences.MAP_STRING_STRING).get())
                .doOnSuccess(map -> {
                    assertThat(map.keySet().size(), is(3));
                    assertTrue(map.containsKey(tldbKey));
                    assertThat(map.get(tldbKey), is(tldbValue));
                }).test().assertNoErrors().dispose();
    }

    @Test
    public void testCacheOperationsWithParameters() {
        startApplicationModuleParameterCache();
        var helloReq = new HelloRequest();
        helloReq.setMessage("hi");
        new EventHandler().processEvent(contextSpy, helloReq)
                .map(x -> Json.decodeValue(x.getMessage(), TypeReferences.MAP_STRING_STRING).get())
                .doOnSuccess(map -> {
                    assertThat(map.keySet().size(), is(3));
                    assertFalse(map.containsKey(tldbKey));
                }).test().assertNoErrors().dispose();
    }

    @Test
    public void testWriteExpiryCache() {
        long duration = 2L;
        TimeUnit durationUnit = TimeUnit.SECONDS;
        var cache = dnpContext.instanceCache().createCache(25,
                CacheExpirationPolicy.TIME_AFTER_LAST_WRITE, duration, durationUnit);
        // Populate cache
        prepareCacheEntries(cache);
        assertValuePresent(cache);
        try {
            Thread.sleep(1000L);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
        cache.put(key, "value2");
        try {
            Thread.sleep(1500L);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
        assertEquals(cache.get(key), "value2");
        assertThat(cache.get(tldbKey), is(nullValue()));
        putIntoCache.forEach((key1, value1) -> assertThat(cache.get(key1), nullValue()));
    }

    @Test
    public void testAccessExpiryCache() {
        long duration = 2L;
        TimeUnit durationUnit = TimeUnit.SECONDS;
        var cache = dnpContext.instanceCache().createCache(25,
                CacheExpirationPolicy.TIME_AFTER_LAST_ACCESS, duration, durationUnit);
        // Populate cache
        prepareCacheEntries(cache);
        assertValuePresent(cache);
        try {
            Thread.sleep(1000L);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
        cache.get(key);
        try {
            Thread.sleep(1500L);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
        assertThat(cache.get(key), is(value));
        assertThat(cache.get(tldbKey), is(nullValue()));
        putIntoCache.forEach((key1, value1) -> assertThat(cache.get(key1), nullValue()));
    }

    private void assertValuePresent(ContextCache<Object, Object> cache) {
        assertThat(cache.get(key), is(value));
        assertThat(cache.get(tldbKey), is(tldbValue));
        putIntoCache.forEach((key1, value1) -> assertThat(cache.get(key1), is(value1)));
    }

    private void prepareCacheEntries(ContextCache<Object, Object> cache) {
        cache.put(key, value);
        cache.put(tldbKey, tldbValue);
        cache.put(putIntoCache);
    }

    @Test
    public void testCacheClear() {
        var cache = dnpContext.instanceCache().createCache();

        // Populate cache
        prepareCacheEntries(cache);
        assertValuePresent(cache);

        // Remove one entry
        cache.remove(key);
        assertThat(cache.get(key), is(nullValue()));

        // Clear all
        cache.clear();
        assertThat(cache.get(tldbKey), is(nullValue()));
        putIntoCache.keySet().forEach(key1 -> assertThat(cache.get(key1), is(nullValue())));
    }

    private void startApplicationModuleNormalCache() {
        appModule = new DnpApplicationModuleHolderRx(new AppModule());
        disposable = appModule.onStart(contextSpy).subscribe();
    }

    private void startApplicationModuleLoadingCache() {
        appModule = new DnpApplicationModuleHolderRx(new AppModuleLoading());
        appModule.onStart(contextSpy).subscribe();
        disposable = appModule.onStart(contextSpy).subscribe();
    }

    private void startApplicationModuleParameterCache() {
        appModule = new DnpApplicationModuleHolderRx(new AppModuleCacheParameter());
        appModule.onStart(contextSpy).subscribe();
        disposable = appModule.onStart(contextSpy).subscribe();
    }

    private void startApplicationModuleParameterLoadingCache() {
        appModule = new DnpApplicationModuleHolderRx(new AppModuleParametersLoading());
        appModule.onStart(contextSpy).subscribe();
        disposable = appModule.onStart(contextSpy).subscribe();
    }

    class EventHandler extends DnpEventHandlerRx<HelloRequest, HelloResponse> {

        @Override
        public Single<HelloResponse> processEvent(DnpContextRx context, HelloRequest event) {
            return Single.fromCallable(() -> {
                var cache = context.instanceCache().getCache();
                cache.put(key, value);
                cache.put(putIntoCache);
                var resp = cache.get(tldbKey);
                var simpleGet = cache.get(key);

                var helloResp = new HelloResponse();

                List<Pair<String, String>> vals = new ArrayList<>();
                for (Object s : putIntoCache.keySet()) {
                    var res = cache.get(s);
                    if (res != null)
                        vals.add(Pair.of((String) s, (String) res));
                }
                Map<Object, Object> respMap = new HashMap<>();
                if (simpleGet != null)
                    respMap.put(key, simpleGet);
                if (resp != null)
                    respMap.put(tldbKey, resp);
                for (Pair<String, String> keyValPair : vals) {
                    respMap.put(keyValPair.getKey(), keyValPair.getValue());
                }

                helloResp.setMessage(Json.encode(respMap).get());
                return helloResp;
            });
        }
    }
}


class AppModule implements DnpApplicationModuleRx {
    @Override
    public Completable start(DnpContextRx context) {
        context.instanceCache().createCache();
        return Completable.fromAction(() -> {
            context.log().info("Executed Inside ApplicationModuleRX");
            Thread.sleep(1000);
        });
    }

    @Override
    public Completable finish(DnpContextRx context) {
        context.instanceCache().getCache().clear();
        return Completable.complete();
    }
}

class AppModuleCacheParameter implements DnpApplicationModuleRx {
    @Override
    public Completable start(DnpContextRx context) {
        context.instanceCache().createCache(3, 5, TimeUnit.DAYS);
        return Completable.fromAction(() -> {
            context.log().info("Executed Inside ApplicationModuleRX");
            Thread.sleep(1000);
        });
    }

    @Override
    public Completable finish(DnpContextRx context) {
        context.instanceCache().getCache().clear();
        return Completable.complete();
    }
}

class AppModuleLoading implements DnpApplicationModuleRx {
    @Override
    public Completable start(DnpContextRx context) {
        context.instanceCache().createCache((param) -> {
            ReadContext readContext1 = new ReadContext();
            return context.worldview().tldb().getOne(String.valueOf(param), readContext1).blockingGet().documents()
                    .get(0).payload().get();
        });
        return Completable.fromAction(() -> {
            context.log().info("Executed Inside ApplicationModuleRX");
            Thread.sleep(1000);
        });
    }

    @Override
    public Completable finish(DnpContextRx context) {
        context.instanceCache().getCache().clear();
        return Completable.complete();
    }
}

class AppModuleParametersLoading implements DnpApplicationModuleRx {
    @Override
    public Completable start(DnpContextRx context) {
        context.instanceCache().createCache(3, 10, TimeUnit.DAYS,
                (param) -> {
                    ReadContext readContext1 = new ReadContext();
                    return context.worldview().tldb().getOne(String.valueOf(param), readContext1).blockingGet()
                            .documents()
                            .get(0).payload().get();
                });
        return Completable.fromAction(() -> {
            context.log().info("Executed Inside ApplicationModuleRX");
            Thread.sleep(1000);
        });
    }

    @Override
    public Completable finish(DnpContextRx context) {
        context.instanceCache().getCache().clear();
        return Completable.complete();
    }
}