package com.tracelink.dnp.sdk.graal.pool;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.graal.ESModuleIO;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({DefaultMetricRegistry.class})
public class StandardContextPoolTest extends JsTestBase {

    private static final String scriptLocationBase = "src/test/resources/js/pool/";

    private ContextLogger contextLogger;
    private GraalEngine graalEngine;
    private final Map<String, Object> configMap = Maps.newHashMap();
    private final ConcurrentHashMap<String, Source> sourceMap = new ConcurrentHashMap<>();

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        contextLogger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        graalEngine = new GraalEngine(vertx, contextLogger);

        DefaultMetricRegistry metricRegistry = PowerMockito.mock(DefaultMetricRegistry.class);
        PowerMockito.mockStatic(DefaultMetricRegistry.class);
        PowerMockito.when(DefaultMetricRegistry.instance()).thenReturn(metricRegistry);
    }

    @Test
    public void borrowReturnContextTest() {
        configMap.put("jsContextMinIdle", 1);
        configMap.put("jsContextMaxIdle", 1);
        configMap.put("jsContextMaxTotal", 3);

        GraalContextPool pool = createPool();

        // Borrow a context
        Try<GraalContext> contextTry = pool.borrowContext();
        assertThat(contextTry.isSuccess(), is(true));
        GraalContext context = contextTry.get();

        // Return
        Try<Void> returnTry = pool.returnContext(context);
        assertThat(returnTry.isSuccess(), is(true));

        // Get it back again
        contextTry = pool.borrowContext();

        // Should be the same context
        assertThat(contextTry.isSuccess(), is(true));
        assertThat(contextTry.get().hashCode(), is(context.hashCode()));
    }

    @Test
    public void borrowContextFailMaxCount() {
        int maxTotal = 3;
        int getTotal = maxTotal + 1;

        configMap.put("jsContextMinIdle", 1);
        configMap.put("jsContextMaxIdle", 1);
        configMap.put("jsContextMaxTotal", maxTotal);

        GraalContextPool pool = createPool();

        List<Try<GraalContext>> contextTries =
                IntStream.range(0, getTotal).mapToObj(i -> pool.borrowContext()).collect(Collectors.toList());

        for (int i = 0; i < getTotal; i++) {
            Try<GraalContext> contextTry = contextTries.get(i);
            if (i < maxTotal) {
                assertThat(contextTry.isSuccess(), is(true));
            } else {
                assertThat(contextTry.isSuccess(), is(false));
                assertThat(contextTry.getCause(), is(instanceOf(ServiceTemporaryUnavailableException.class)));
            }
        }
    }

    @Test
    public void testReuseContext() throws Throwable {
        GraalContextPool pool = createPool();

        // Borrow a context and run handler-1
        Try<GraalContext> contextTry = pool.borrowContext();
        assertThat(contextTry.isSuccess(), is(true));
        GraalContext context = contextTry.get();

        String message = executeHandler(context, "handleEvent1.js");
        assertThat(message, is("handleEvent-1"));

        // Return context to pool
        pool.returnContext(context);
        Thread.sleep(1100);

        // Re-borrow context for handler-2
        contextTry = pool.borrowContext();
        assertThat(contextTry.isSuccess(), is(true));
        assertThat(contextTry.get().hashCode(), is(context.hashCode()));

        context = contextTry.get();
        message = executeHandler(context, "handleEvent2.js");
        assertThat(message, is("handleEvent-2"));

        // Return context to pool
        pool.returnContext(context);
        Thread.sleep(1100);

        // Re-borrow context for handler-1 again
        contextTry = pool.borrowContext();
        assertThat(contextTry.isSuccess(), is(true));
        assertThat(contextTry.get().hashCode(), is(context.hashCode()));

        context = contextTry.get();
        message = executeHandler(context, "handleEvent1.js");
        assertThat(message, is("handleEvent-1"));
    }

    @Test
    public void getStatsTest() throws Throwable {
        configMap.put("jsContextMinIdle", 1);
        configMap.put("jsContextMaxIdle", 2);
        configMap.put("jsContextMaxTotal", 4);

        GraalContextPool pool = createPool();
        Map<String, Object> stats = pool.getStats();
        assertThat(stats.containsKey("numActive"), is(true));
        assertThat(stats.containsKey("numIdle"), is(true));
        assertThat(stats.get("numActive"), is(0));
        assertThat(stats.get("numIdle"), is(0));

        GraalContext context1 = pool.borrowContext().orElseThrow(ex -> ex);
        stats = pool.getStats();
        assertThat(stats.get("numActive"), is(1));
        assertThat(stats.get("numIdle"), is(0));

        pool.returnContext(context1);
        stats = pool.getStats();
        assertThat(stats.get("numActive"), is(0));
        assertThat(stats.get("numIdle"), is(1));

        context1 = pool.borrowContext().orElseThrow(ex -> ex);
        GraalContext context2 = pool.borrowContext().orElseThrow(ex -> ex);
        GraalContext context3 = pool.borrowContext().orElseThrow(ex -> ex);
        stats = pool.getStats();
        assertThat(stats.get("numActive"), is(3));
        assertThat(stats.get("numIdle"), is(0));

        pool.returnContext(context1);
        pool.returnContext(context2);
        stats = pool.getStats();
        assertThat(stats.get("numActive"), is(1));
        assertThat(stats.get("numIdle"), is(2));

        pool.returnContext(context3);
        stats = pool.getStats();
        assertThat(stats.get("numActive"), is(0));
        assertThat(stats.get("numIdle"), is(2));
    }

    private GraalContextPool createPool() {
        return new StandardContextPool("std", graalEngine, configMap, ".", contextLogger);
    }

    private String executeHandler(GraalContext context, String scriptName) throws Throwable {
        return Try.ofNullable(getSource(scriptName))
                .map(context::eval)
                .map(val -> val.getMember("handleEvent"))
                .filter(Objects::nonNull)
                .map(Value::execute)
                .map(val -> val.as(Map.class))
                .peek(map -> contextLogger.info("Now from {} it's [{}]", scriptName, map.get("now")))
                .map(map -> map.get("message"))
                .map(Object::toString)
                .orElseThrow(ex -> ex);
    }

    private Source getSource(String scriptName) {
        return sourceMap.computeIfAbsent(scriptName, name -> {
            Path filePath = Path.of(scriptLocationBase, scriptName).toAbsolutePath().normalize();
            return Try.success(filePath.toString())
                    .flatMap(filename -> ESModuleIO.adaptFile(filename, Collections.singletonList("handleEvent")))
                    .mapTry(pair -> {
                        String contentType = scriptName.endsWith(".mjs")
                                ? "application/javascript+module"
                                : "application/javascript";

                        return Source.newBuilder(JsUtils.LANG, pair.getRight(), pair.getLeft())
                                .name(pair.getLeft())
                                .mimeType(contentType)
                                .build();
                    })
                    .getOrElseGet(ex -> null);
        });
    }
}
