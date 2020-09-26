package com.tracelink.dnp.sdk.graal.pool;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalContextPoolBuilder;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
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
@PrepareForTest({DefaultMetricRegistry.class})
public class BottomlessContextPoolTest {

    private GraalEngine graalEngine;
    private final Map<String, Object> configMap = Maps.newHashMap();

    @Before
    public void beforeEach() {
        Vertx vertx = PowerMockito.mock(Vertx.class);
        ContextLogger contextLogger = PowerMockito.mock(ContextLogger.class);

        graalEngine = new GraalEngine(vertx, contextLogger);

        DefaultMetricRegistry metricRegistry = PowerMockito.mock(DefaultMetricRegistry.class);
        PowerMockito.mockStatic(DefaultMetricRegistry.class);
        PowerMockito.when(DefaultMetricRegistry.instance()).thenReturn(metricRegistry);
    }

    @Test
    public void borrowReturnContextTest() {
        GraalContextPool pool = new BottomlessContextPool("std", graalEngine, Maps.newHashMap(), ".");

        // Borrow a context
        Try<GraalContext> contextTry = pool.borrowContext();
        assertThat(contextTry.isSuccess(), is(true));
        GraalContext context = contextTry.get();
        assertThat(pool.getStats().get("numActive"), is(1L));

        // Return
        Try<Void> returnTry = pool.returnContext(context);
        assertThat(returnTry.isSuccess(), is(true));
        assertThat(pool.getStats().get("numActive"), is(0L));

        // Get it back again
        contextTry = pool.borrowContext();

        // Should not be the same context
        assertThat(contextTry.isSuccess(), is(true));
        assertThat(contextTry.get().hashCode(), is(not(context.hashCode())));
        assertThat(pool.getStats().get("numActive"), is(1L));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void configTest() {
        int maxTotal = 99;
        Map<String, String> jsContextOptions = Map.of(
                "js.strict", "true"
        );

        configMap.put("jsContextMinIdle", 10);
        configMap.put("jsContextMaxIdle", 11);
        configMap.put("jsContextMaxTotal", maxTotal);
        configMap.put("jsContextOptions", Json.encode(jsContextOptions));

        BottomlessContextPool pool = new BottomlessContextPool("std", graalEngine, configMap, ".");
        assertThat(pool.borrowContext().isSuccess(), is(true));

        Map<String, Object> cfg = pool.getConfig();
        assertThat(cfg, is(not(nullValue())));
        assertThat(cfg.get("type"), is(GraalContextPoolBuilder.PoolType.BOTTOMLESS));
        assertThat(cfg.get("contextOptions"), is(jsContextOptions));

        var poolConfig = (Map<String, Object>) cfg.get("poolConfig");
        assertThat(poolConfig.get("maxTotal"), is(maxTotal));
    }
}
