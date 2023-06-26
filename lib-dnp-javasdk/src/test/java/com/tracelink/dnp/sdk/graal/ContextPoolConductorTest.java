package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.HotReloadConfigMessage;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Map;

import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class, DefaultMetricRegistry.class, ContextPoolConductor.class})
public class ContextPoolConductorTest {

    private Vertx vertx;
    private ContextLogger logger;
    private VerticleMessenger messenger;

    @Before
    public void beforeEach() {
        TestUtils.setupThreading();

        vertx = PowerMockito.mock(Vertx.class);
        logger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        messenger = new VerticleMessenger();

        DefaultMetricRegistry metricRegistry = PowerMockito.mock(DefaultMetricRegistry.class);
        PowerMockito.mockStatic(DefaultMetricRegistry.class);
        PowerMockito.when(DefaultMetricRegistry.instance(any(ModuleContext.class))).thenReturn(metricRegistry);
    }

    @After
    public void afterEach() {
        messenger.close();
    }

    @Test
    public void testJavaApp() {
        JsPoolOptions jsPoolOptions = new JsPoolOptions().withMinIdle(0).withMaxIdle(20).withMaxTotal(100);
        ModuleContext moduleContext = buildModuleContext(ModuleType.JAVA, buildConfigMap(null, jsPoolOptions));
        ContextPoolConductor conductor = new ContextPoolConductor(vertx, moduleContext, messenger, logger);
        var standardPool = getPool(conductor, "standardPool");
        var debugPool = getPool(conductor, "debugPool");

        // Only bottomless pool should be created
        assertThat(standardPool, is(notNullValue()));
        assertThat(debugPool, is(nullValue()));

        // Verify pools were created with correct values
        verifyStandardPool(standardPool, jsPoolOptions);
    }

    @Test
    public void testJsAppNoDebug() {
        JsContextOptions jsContextOptions = new JsContextOptions();
        JsPoolOptions jsPoolOptions = new JsPoolOptions().withMinIdle(0).withMaxIdle(20).withMaxTotal(100);
        var configMap = buildConfigMap(jsContextOptions, jsPoolOptions);
        configMap.put("enableHotReload", true);

        ModuleContext moduleContext = buildModuleContext(ModuleType.JAVASCRIPT, configMap);
        ContextPoolConductor conductor = new ContextPoolConductor(vertx, moduleContext, messenger, logger);
        var standardPool = getPool(conductor, "standardPool");
        var debugPool = getPool(conductor, "debugPool");

        // Standard and bottomless, no debug
        assertThat(standardPool, is(notNullValue()));
        assertThat(debugPool, is(nullValue()));

        // Verify pools were created with correct values
        verifyStandardPool(standardPool, jsPoolOptions);
    }

    @Test
    public void testJsAppDebug() {
        JsContextOptions jsContextOptions = new JsContextOptions().withDebuggingSource("hld1");
        JsPoolOptions jsPoolOptions = new JsPoolOptions().withMinIdle(0).withMaxIdle(20).withMaxTotal(100);
        ModuleContext moduleContext = buildModuleContext(ModuleType.JAVASCRIPT, buildConfigMap(jsContextOptions, jsPoolOptions));
        ContextPoolConductor conductor = new ContextPoolConductor(vertx, moduleContext, messenger, logger);

        // Simulate DebugController updating debugging config
        JsonObject.mapFrom(jsContextOptions)
                .onSuccess(options -> messenger.publish(VerticleTopic.REMOTE_DEBUG_CONFIG_CHANGE, options));
        messenger.waitForPublish();

        var standardPool = getPool(conductor, "standardPool");
        var debugPool = getPool(conductor, "debugPool");

        // Should have all pools
        assertThat(standardPool, is(notNullValue()));
        assertThat(debugPool, is(notNullValue()));

        // Verify pools were created with correct values
        verifyStandardPool(standardPool, jsPoolOptions);
        verifyDebugPool(debugPool);
    }

    @Test
    public void testHotReloadConfigChange() {
        ModuleContext moduleContext = buildModuleContext(ModuleType.JAVASCRIPT, Maps.newHashMap());
        ContextPoolConductor conductor = new ContextPoolConductor(vertx, moduleContext, messenger, logger);

        // Enable
        HotReloadConfigMessage message = new HotReloadConfigMessage(true);
        messenger.publish(VerticleTopic.HOT_RELOAD_CONFIG_CHANGE, message);
        messenger.waitForPublish();

        ContextBuildOptions buildOptions = conductor.getBuildOptions();
        assertThat(buildOptions, is(notNullValue()));
        assertThat(buildOptions.isEnableHotReload(), is(true));

        // Disable
        message = new HotReloadConfigMessage(false);
        messenger.publish(VerticleTopic.HOT_RELOAD_CONFIG_CHANGE, message);
        messenger.waitForPublish();

        buildOptions = conductor.getBuildOptions();
        assertThat(buildOptions, is(notNullValue()));
        assertThat(buildOptions.isEnableHotReload(), is(false));
    }

    private Map<String, Object> buildConfigMap(JsContextOptions jsContextOptions, JsPoolOptions jsPoolOptions) {
        Map<String, Object> configMap = Maps.newHashMap();

        Try.ofNullable(jsContextOptions)
                .flatMap(JsonObject::mapFrom)
                .map(JsonObject::getMap)
                .onSuccess(map -> configMap.put("jsContextOptions", map));

        Try.ofNullable(jsPoolOptions)
                .flatMap(JsonObject::mapFrom)
                .map(JsonObject::getMap)
                .onSuccess(map -> configMap.put("jsPoolOptions", map));

        return configMap;
    }

    private ModuleContext buildModuleContext(ModuleType moduleType, Map<String, Object> configMap) {
        return ModuleContext.builder()
                .withModuleName("ContextPoolConductorTest")
                .withBuildName("1.0.0-SNAPSHOT")
                .withDeployedAt(".")
                .withModuleType(moduleType.name())
                .withConfigMap(configMap)
                .build();
    }

    private GenericReferencedObjectPool<GraalContext> getPool(ContextPoolConductor conductor, String name) {
        return Whitebox.getInternalState(conductor, name);
    }

    private GenericObjectPool<ReferencedObject<GraalContext>> getObjectPool(GenericReferencedObjectPool<GraalContext> pool) {
        return Whitebox.getInternalState(pool, "objectPool");
    }

    /**
     * Verify debug pool.
     */
    private void verifyDebugPool(GenericReferencedObjectPool<GraalContext> pool) {
        String name = Whitebox.getInternalState(pool, "name");
        assertThat(name, endsWith("_debug"));

        var objectPool = getObjectPool(pool);

        assertThat(objectPool, is(notNullValue()));
        assertThat(objectPool.getMinIdle(), is(0));
        assertThat(objectPool.getMaxIdle(), is(1));
        assertThat(objectPool.getMaxTotal(), is(1));
    }

    /**
     * Verify standard pool.
     */
    private void verifyStandardPool(GenericReferencedObjectPool<GraalContext> pool, JsPoolOptions jsPoolOptions) {
        String name = Whitebox.getInternalState(pool, "name");
        assertThat(name, endsWith("_standard"));

        var objectPool = getObjectPool(pool);

        assertThat(objectPool, is(notNullValue()));
        assertThat(objectPool.getMinIdle(), is(jsPoolOptions.getMinIdle()));
        assertThat(objectPool.getMaxIdle(), is(jsPoolOptions.getMaxIdle()));
        assertThat(objectPool.getMaxTotal(), is(jsPoolOptions.getMaxTotal()));
        assertThat(objectPool.getTimeBetweenEvictionRunsMillis(), is(jsPoolOptions.getTimeBetweenEvictionRunsMillis()));
        assertThat(objectPool.getSoftMinEvictableIdleTimeMillis(), is(jsPoolOptions.getSoftMinEvictableIdleTimeMillis()));
    }
}
