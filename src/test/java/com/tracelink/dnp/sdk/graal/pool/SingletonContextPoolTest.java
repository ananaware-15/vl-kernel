package com.tracelink.dnp.sdk.graal.pool;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalContextPoolBuilder;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.MapUtils;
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
    private ContextLogger logger;
    private final Map<String, Object> configMap = Maps.newHashMap();

    @Before
    public void beforeEach() {
        Vertx vertx = PowerMockito.mock(Vertx.class);
        logger = PowerMockito.mock(ContextLogger.class);
        graalEngine = new GraalEngine(vertx, logger);
    }

    @Test
    public void borrowReturnContextTest() {
        GraalContextPool pool = new SingletonContextPool("std", graalEngine, Maps.newHashMap(), ".", logger);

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
        Map<String, String> contextOptions = Map.of("js.strict", "true");

        configMap.put("jsContextMinIdle", 10);
        configMap.put("jsContextMaxIdle", 11);
        configMap.put("jsContextMaxTotal", 30);
        configMap.put("jsContextOptions", Map.of("js.strict", true));

        GraalContextPool pool = new SingletonContextPool("std", graalEngine, configMap, ".", logger);
        assertThat(pool.borrowContext().isSuccess(), is(true));

        Map<String, Object> cfg = pool.getConfig();
        assertThat(cfg, is(not(nullValue())));
        assertThat(cfg.get("type"), is(GraalContextPoolBuilder.PoolType.SINGLETON));
        assertThat(cfg.get("contextOptions"), is(contextOptions));
    }

    @Test
    public void getAndNormalizeContextOptionsTest() {
        Map<String, Object> configMap = Maps.newHashMap();
        //test no context options. Therefore the debug is disabled
        GraalContextPool pool = new SingletonContextPool("std", graalEngine, configMap, ".", logger);
        assertThat(MapUtils.getMap(pool.getConfig(), "contextOptions").isEmpty(), is(true));

        String name = "testSourceCode";
        //test debug enabled with only debuggingSource configured
        configMap.put("jsContextOptions", Map.of("debuggingSource", name));
        pool = new SingletonContextPool(name, graalEngine, configMap, ".", logger);
        assertThat(getContextOptions(pool).containsKey("debuggingSource"), is(false));
        assertThat(getContextOptions(pool).get("inspect"), is("localhost:9229"));

        //test debug enabled with inspect option set to empty
        configMap.put("jsContextOptions",
                Map.of("debuggingSource", name,
                        "inspect", ""));
        pool = new SingletonContextPool(name, graalEngine, configMap, ".", logger);
        assertThat(getContextOptions(pool).containsKey("debuggingSource"), is(false));
        assertThat(getContextOptions(pool).get("inspect"), is("localhost:9229"));

        //test debug enabled with inspect option set to specific host and port
        configMap.put("jsContextOptions",
                Map.of("debuggingSource", name,
                        "inspect", "eth0:1234"));
        pool = new SingletonContextPool(name, graalEngine, configMap, ".", logger);
        assertThat(getContextOptions(pool).containsKey("debuggingSource"), is(false));
        assertThat(getContextOptions(pool).get("inspect"), is("eth0:1234"));

        //test debug enabled with inspect option set to specific port and other inspect options
        configMap.put("jsContextOptions",
                Map.of("debuggingSource", name,
                        "inspect", 1234,
                        "inspect.Path", "local",
                        "inspect.Suspend", false));
        pool = new SingletonContextPool(name, graalEngine, configMap, ".", logger);
        assertThat(getContextOptions(pool).containsKey("debuggingSource"), is(false));
        assertThat(getContextOptions(pool).get("inspect"), is("localhost:1234"));
        assertThat(getContextOptions(pool).get("inspect.Path"), is("local"));
        assertThat(getContextOptions(pool).get("inspect.Suspend"), is("false"));

        //test debug options with inspect option set to specific port and other inspect options
        //but the name of the debuggingSource does not match.
        //Therefore the inspect options should not be part of the contextOptions
        configMap.put("jsContextOptions",
                Map.of("debuggingSource", name,
                        "inspect", 1234,
                        "inspect.Path", "local",
                        "inspect.Suspend", false));
        pool = new SingletonContextPool("handler1", graalEngine, configMap, ".", logger);
        assertThat(getContextOptions(pool).containsKey("debuggingSource"), is(false));
        assertThat(getContextOptions(pool).containsKey("inspect"), is(false));
        assertThat(getContextOptions(pool).containsKey("inspect.Path"), is(false));
        assertThat(getContextOptions(pool).containsKey("inspect.Suspend"), is(false));
    }

    private Map<?, ?> getContextOptions(GraalContextPool pool) {
        return MapUtils.getMap(pool.getConfig(), "contextOptions");
    }
}
