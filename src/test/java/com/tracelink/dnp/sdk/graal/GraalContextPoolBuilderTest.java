package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.pool.StandardContextPool;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Collections;
import java.util.Map;

import static com.tracelink.dnp.sdk.graal.GraalContextPoolBuilder.PoolType.STANDARD;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({GenericObjectPoolConfig.class, DefaultMetricRegistry.class})
public class GraalContextPoolBuilderTest {

    private static GraalEngine graalEngine;

    @BeforeClass
    public static void beforeAll() {
        Vertx vertx = PowerMockito.mock(Vertx.class);
        ContextLogger logger = PowerMockito.mock(ContextLogger.class);
        graalEngine = new GraalEngine(vertx, logger);
    }

    @Before
    public void beforeEach() {
        DefaultMetricRegistry metricRegistry = PowerMockito.mock(DefaultMetricRegistry.class);
        PowerMockito.mockStatic(DefaultMetricRegistry.class);
        PowerMockito.when(DefaultMetricRegistry.instance()).thenReturn(metricRegistry);
    }

    @Test
    public void buildWithDefaultConfigSuccess() {
        GraalContextPool pool = GraalContextPool.builder().withEngine(graalEngine).build(STANDARD);
        assertThat(pool, is(not(nullValue())));

        // Make sure config defaults are set
        var config = pool.getConfig();
        assertThat(config.get("type"), is(STANDARD));
        assertThat(config.get("contextOptions"), is(Collections.emptyMap()));

        var poolConfig = getPoolConfig(config);
        assertThat(poolConfig.get("minIdle"), is(StandardContextPool.DEFAULT_MIN_IDLE));
        assertThat(poolConfig.get("maxIdle"), is(StandardContextPool.DEFAULT_MAX_IDLE));
        assertThat(poolConfig.get("maxTotal"), is(StandardContextPool.DEFAULT_MAX_TOTAL));
        assertThat(poolConfig.get("softMinEvictableIdleTimeMillis"), is(StandardContextPool.DEFAULT_SOFT_IDLE_TIME_MS));
        assertThat(poolConfig.get("minEvictableIdleTimeMillis"), is(StandardContextPool.DEFAULT_IDLE_TIME_MS));
    }

    @Test
    public void buildWithModuleContextSuccess() {
        int minIdle = StandardContextPool.DEFAULT_MIN_IDLE + 1;
        int maxIdle = StandardContextPool.DEFAULT_MAX_IDLE + 2;
        int maxTotal = StandardContextPool.DEFAULT_MAX_TOTAL * 2;

        Map<String, Object> configMap = Map.of(
                "jsContextMinIdle", minIdle,
                "jsContextMaxIdle", maxIdle,
                "jsContextMaxTotal", maxTotal
        );

        ModuleContext context = PowerMockito.mock(ModuleContext.class);
        PowerMockito.when(context.getConfigMap()).thenReturn(configMap);

        GraalContextPool pool = GraalContextPool.builder().withEngine(graalEngine).withModuleContext(context).build(STANDARD);
        assertThat(pool, is(not(nullValue())));

        // Make sure config overrides are set
        var config = pool.getConfig();
        assertThat(config.get("type"), is(STANDARD));
        assertThat(config.get("contextOptions"), is(Collections.emptyMap()));

        var poolConfig = getPoolConfig(config);
        assertThat(poolConfig.get("minIdle"), is(minIdle));
        assertThat(poolConfig.get("maxIdle"), is(maxIdle));
        assertThat(poolConfig.get("maxTotal"), is(maxTotal));
        assertThat(poolConfig.get("softMinEvictableIdleTimeMillis"), is(StandardContextPool.DEFAULT_SOFT_IDLE_TIME_MS));
        assertThat(poolConfig.get("minEvictableIdleTimeMillis"), is(StandardContextPool.DEFAULT_IDLE_TIME_MS));
    }

    @Test
    public void buildWithConfigSuccess() {
        int minIdle = StandardContextPool.DEFAULT_MIN_IDLE + 1;
        int maxIdle = StandardContextPool.DEFAULT_MAX_IDLE + 2;
        int maxTotal = StandardContextPool.DEFAULT_MAX_TOTAL * 2;
        long softIdleTime = StandardContextPool.DEFAULT_SOFT_IDLE_TIME_MS * 2;
        long idleTime = StandardContextPool.DEFAULT_IDLE_TIME_MS * 2;
        Map<String, String> options = Map.of(
                "inspect", "4242",
                "inspect.Path", "/path/to/my/thing"
        );

        Map<String, Object> configMap = Map.of(
                "jsContextMinIdle", minIdle,
                "jsContextMaxIdle", maxIdle,
                "jsContextMaxTotal", maxTotal,
                "jsContextSoftIdleEvictMs", softIdleTime,
                "jsContextIdleEvictMs", idleTime,
                "jsContextOptions", Json.encode(options)
        );

        GraalContextPool pool = GraalContextPool.builder().withEngine(graalEngine).withConfig(configMap).build(STANDARD);
        assertThat(pool, is(not(nullValue())));

        // Make sure config overrides are set
        var config = pool.getConfig();
        assertThat(config.get("type"), is(STANDARD));
        assertThat(config.get("contextOptions"), is(options));

        var poolConfig = getPoolConfig(config);
        assertThat(poolConfig.get("minIdle"), is(minIdle));
        assertThat(poolConfig.get("maxIdle"), is(maxIdle));
        assertThat(poolConfig.get("maxTotal"), is(maxTotal));
        assertThat(poolConfig.get("softMinEvictableIdleTimeMillis"), is(softIdleTime));
        assertThat(poolConfig.get("minEvictableIdleTimeMillis"), is(idleTime));
    }

    @Test(expected = IllegalArgumentException.class)
    public void buildFailMissingEngine() {
        GraalContextPool.builder().build(STANDARD);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> getPoolConfig(Map<String, Object> config) {
        return (Map<String, Object>) config.get("poolConfig");
    }
}
