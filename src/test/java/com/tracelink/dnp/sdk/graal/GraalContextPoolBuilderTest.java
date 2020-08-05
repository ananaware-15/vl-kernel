package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({GenericObjectPoolConfig.class})
public class GraalContextPoolBuilderTest {

    private static GraalEngine graalEngine;

    @BeforeClass
    public static void beforeAll() {
        Vertx vertx = PowerMockito.mock(Vertx.class);
        ContextLogger logger = PowerMockito.mock(ContextLogger.class);
        graalEngine = new GraalEngine(vertx, logger);
    }

    @Test
    public void buildWithDefaultConfigSuccess() {
        GraalContextPool pool = GraalContextPool.builder().withEngine(graalEngine).build();
        assertThat(pool, is(not(nullValue())));

        // Make sure config defaults are set
        var config = ((GraalContextPoolImpl) pool).getConfig();
        assertThat(config.get("jsContextMinIdle"), is(GraalContextPoolImpl.DEFAULT_MIN_IDLE));
        assertThat(config.get("jsContextMaxIdle"), is(GraalContextPoolImpl.DEFAULT_MAX_IDLE));
        assertThat(config.get("jsContextMaxTotal"), is(GraalContextPoolImpl.DEFAULT_MAX_TOTAL));
        assertThat(config.get("jsContextOptions"), is(Collections.emptyList()));
    }

    @Test
    public void buildWithModuleContextSuccess() {
        int minIdle = GraalContextPoolImpl.DEFAULT_MIN_IDLE + 1;
        int maxIdle = GraalContextPoolImpl.DEFAULT_MAX_IDLE + 2;
        int maxTotal = GraalContextPoolImpl.DEFAULT_MAX_TOTAL * 2;

        Map<String, Object> configMap = Map.of(
                "jsContextMinIdle", minIdle,
                "jsContextMaxIdle", maxIdle,
                "jsContextMaxTotal", maxTotal
        );

        ModuleContext context = PowerMockito.mock(ModuleContext.class);
        PowerMockito.when(context.getConfigMap()).thenReturn(configMap);

        GraalContextPool pool = GraalContextPool.builder().withEngine(graalEngine).withModuleContext(context).build();
        assertThat(pool, is(not(nullValue())));

        // Make sure config overrides are set
        var config = ((GraalContextPoolImpl) pool).getConfig();
        assertThat(config.get("jsContextMinIdle"), is(minIdle));
        assertThat(config.get("jsContextMaxIdle"), is(maxIdle));
        assertThat(config.get("jsContextMaxTotal"), is(maxTotal));
        assertThat(config.get("jsContextOptions"), is(Collections.emptyList()));
    }

    @Test
    public void buildWithConfigSuccess() {
        int minIdle = GraalContextPoolImpl.DEFAULT_MIN_IDLE + 1;
        int maxIdle = GraalContextPoolImpl.DEFAULT_MAX_IDLE + 2;
        int maxTotal = GraalContextPoolImpl.DEFAULT_MAX_TOTAL * 2;
        Map<String, String> options = Map.of(
                "inspect", "4242",
                "inspect.Path", "/path/to/my/thing"
        );

        Map<String, Object> configMap = Map.of(
                "jsContextMinIdle", minIdle,
                "jsContextMaxIdle", maxIdle,
                "jsContextMaxTotal", maxTotal,
                "jsContextOptions", Json.encode(options)
        );

        GraalContextPool pool = GraalContextPool.builder().withEngine(graalEngine).withConfig(configMap).build();
        assertThat(pool, is(not(nullValue())));

        // Make sure config overrides are set
        var config = ((GraalContextPoolImpl) pool).getConfig();
        assertThat(config.get("jsContextMinIdle"), is(minIdle));
        assertThat(config.get("jsContextMaxIdle"), is(maxIdle));
        assertThat(config.get("jsContextMaxTotal"), is(maxTotal));

        List<? extends Pair<String, String>> expected = Arrays.asList(
                Pair.of("inspect", "4242"),
                Pair.of("inspect.Path", "/path/to/my/thing")
        );
        assertThat(config.get("jsContextOptions"), is(expected));
    }

    @Test(expected = IllegalArgumentException.class)
    public void buildFailMissingEngine() {
        GraalContextPool.builder().build();
    }
}
