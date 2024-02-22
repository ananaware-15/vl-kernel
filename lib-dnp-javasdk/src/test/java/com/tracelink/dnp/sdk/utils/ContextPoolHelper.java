package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotEngine;
import com.tracelink.dnp.sdk.polyglot.RestrictedFileSystem;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.testutils.annotations.HostExport;
import io.vertx.core.Handler;
import io.vertx.core.file.FileSystem;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.powermock.api.mockito.PowerMockito;

import java.nio.file.Path;
import java.util.Collections;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

public class ContextPoolHelper {

    private static final Path BASE_ROOT_DIRECTORY = Path.of("target/test-classes").toAbsolutePath();

    private static final Vertx vertx;
    private static final ContextLogger contextLogger;
    private static GenericReferencedObjectPool<PolyglotContext> genericReferencedObjectPool = null;

    static {
        EventBus eventBus = PowerMockito.mock(EventBus.class);
        PowerMockito.when(eventBus.unregisterCodec(anyString())).thenReturn(eventBus);
        PowerMockito.when(eventBus.registerCodec(any())).thenReturn(eventBus);

        FileSystem fs = new LocalFileSystem();
        io.vertx.core.Vertx delegate = PowerMockito.mock(io.vertx.core.Vertx.class);
        PowerMockito.when(delegate.fileSystem()).thenReturn(fs);

        vertx = PowerMockito.mock(Vertx.class);
        PowerMockito.when(vertx.eventBus()).thenReturn(eventBus);
        PowerMockito.when(vertx.getDelegate()).thenReturn(delegate);

        PowerMockito.doAnswer(inv -> {
            Handler<Void> handler = inv.getArgument(0);
            handler.handle(null);
            return null;
        }).when(vertx).runOnContext(any());

        contextLogger = UnitTestUtils.createUnitTestLogger(ContextPoolHelper.class);
    }

    @SuppressWarnings({"rawtypes", "resource"})
    public static void initContextPool(ContextLogger logger) {
        GenericObjectPoolConfig poolConfig = new GenericObjectPoolConfig();
        poolConfig.setBlockWhenExhausted(true);
        poolConfig.setLifo(false);
        poolConfig.setFairness(true);
        poolConfig.setMinIdle(0);
        poolConfig.setMaxIdle(0);
        poolConfig.setMaxTotal(1000);

        ModuleContext moduleContext = ModuleContext.builder().build();
        MetricRegistry metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext, metricRegistry);

        var fileSystem = new RestrictedFileSystem(logger, BASE_ROOT_DIRECTORY);
        PolyglotEngine engine = PolyglotEngine.builder()
                .withAllowAccess(Collections.singletonList(HostExport.class))
                .withFileSystem(fileSystem)
                .withLanguage(Language.JavaScript)
                .withLogger(logger)
                .withMetricRegistry(metricRegistry)
                .withVertx(vertx)
                .build();

        genericReferencedObjectPool = GenericReferencedObjectPool.<PolyglotContext>builder()
                .withName("unit-test")
                .withType(PolyglotContext.class)
                .withLogger(logger)
                .withModuleContext(moduleContext)
                .withObjectSupplier(engine::newContext)
                .withPoolConfig(poolConfig)
                .build();
    }

    public static GenericReferencedObjectPool<PolyglotContext> getContextPool() {
        if (genericReferencedObjectPool == null) {
            initContextPool(contextLogger);
        }

        return genericReferencedObjectPool;
    }

    public static ReferencedObject<PolyglotContext> borrowContext() {
        return getContextPool().borrowObject().orElseThrow(RuntimeException::new);
    }

    public static void testPoolEmpty() {
        if (genericReferencedObjectPool != null) {
            var stats = genericReferencedObjectPool.getStats();
            contextLogger.info("Test complete, Graal context pool stats: " + Json.encode(stats));
            assertThat(stats.get("numActive"), is(0));
            assertThat(stats.get("numIdle"), is(0));
            assertThat(stats.get("createdCount"), is(stats.get("destroyedCount")));
            assertThat(stats.get("borrowedCount"), is(stats.get("returnedCount")));
        }
    }
}
