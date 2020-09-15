package com.tracelink.dnp.sdk.graal.pool;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class SingletonContextPoolTest {

    private GraalEngine graalEngine;
    private final Map<String, Object> configMap = Maps.newHashMap();

    @Before
    public void beforeEach() {
        Vertx vertx = PowerMockito.mock(Vertx.class);
        ContextLogger contextLogger = PowerMockito.mock(ContextLogger.class);

        graalEngine = new GraalEngine(vertx, contextLogger);
    }

    @Test
    public void borrowReturnContextTest() {
        GraalContextPool pool = new SingletonContextPool(graalEngine, Maps.newHashMap(), "test");

        // Borrow a context
        Try<GraalContext> contextTry = pool.borrowContext();
        assertThat(contextTry.isSuccess(), is(true));
        GraalContext context = contextTry.get();
        assertThat(pool.getStats().get("numActive"), is(1));

        // Return
        Try<Void> returnTry = pool.returnContext(context);
        assertThat(returnTry.isSuccess(), is(true));
        assertThat(pool.getStats().get("numActive"), is(1));

        // Get it back again
        contextTry = pool.borrowContext();

        // Should be the same context
        assertThat(contextTry.isSuccess(), is(true));
        assertThat(contextTry.get().hashCode(), is(context.hashCode()));
        assertThat(pool.getStats().get("numActive"), is(1));
    }

    @Test
    public void configTest() {
        Map<String, String> jsContextOptions = Map.of(
                "js.strict", "true"
        );

        configMap.put("jsContextMinIdle", 10);
        configMap.put("jsContextMaxIdle", 11);
        configMap.put("jsContextMaxTotal", 30);
        configMap.put("jsContextOptions", Json.encode(jsContextOptions));

        GraalContextPool pool = new SingletonContextPool(graalEngine, configMap, "test");
        assertThat(pool.borrowContext().isSuccess(), is(true));

        Map<String, Object> cfg = pool.getConfig();
        assertThat(cfg, is(not(nullValue())));

        // min/max/total config values are ignored
        assertThat(cfg.get("jsContextMinIdle"), is(0));
        assertThat(cfg.get("jsContextMaxIdle"), is(1));
        assertThat(cfg.get("jsContextMaxTotal"), is(1));

        // context config options should be the same as configured
        assertThat(cfg.get("jsContextOptions"), is(jsContextOptions));
    }
}
