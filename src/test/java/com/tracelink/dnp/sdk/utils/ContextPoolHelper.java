package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.adminutils.test.annotations.HostExport;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.ContextPoolConductor;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import io.reactivex.Completable;
import io.vertx.core.Handler;
import io.vertx.core.file.FileSystem;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.powermock.api.mockito.PowerMockito;

import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

public class ContextPoolHelper {

    private static final Vertx vertx;
    private static final ContextLogger contextLogger;
    private static GenericReferencedObjectPool<GraalContext> genericReferencedObjectPool = null;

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

    public static ContextPoolConductor createConductor() {
        ContextPoolConductor conductor = PowerMockito.mock(ContextPoolConductor.class);
        PowerMockito.when(conductor.onConfigChange(any())).thenReturn(Completable.complete());
        PowerMockito.when(conductor.getPoolForHandler(anyString())).thenAnswer(inv -> {
            String handler = inv.getArgument(0);
            return ContextPoolHelper.getGraalContextPoolForHandler(handler);
        });

        return conductor;
    }

    @SuppressWarnings("rawtypes")
    public static void initGraalContextPool(ContextLogger logger) {
        GenericObjectPoolConfig poolConfig = new GenericObjectPoolConfig();
        poolConfig.setBlockWhenExhausted(true);
        poolConfig.setLifo(false);
        poolConfig.setFairness(true);
        poolConfig.setMinIdle(0);
        poolConfig.setMaxIdle(0);
        poolConfig.setMaxTotal(1000);

        Map<String, String> buildOptions =
                Map.of(GraalEngine.ContextBuildOption.ADDITIONAL_MODULE_LOAD_DIRECTORY,
                        Path.of(".", "src/test/resources").toAbsolutePath().normalize().toString(),
                        GraalEngine.ContextBuildOption.SKIP_FILE_WRITE, "true");

        GraalEngine graalEngine = new GraalEngine(vertx, logger, Collections.singletonList(HostExport.class))
                .withBuildOptions(buildOptions);
        genericReferencedObjectPool = GenericReferencedObjectPool.<GraalContext>builder()
                .withName("unit-test")
                .withType(GraalContext.class)
                .withLogger(logger)
                .withModuleContext(ModuleContext.builder().build())
                .withObjectSupplier(graalEngine::newContext)
                .withPoolConfig(poolConfig)
                .build();
    }

    public static GenericReferencedObjectPool<GraalContext> getGraalContextPoolForHandler() {
        return getGraalContextPoolForHandler("test");
    }

    @SuppressWarnings("unused")
    public static GenericReferencedObjectPool<GraalContext> getGraalContextPoolForHandler(String handlerName) {
        if (genericReferencedObjectPool == null) {
            initGraalContextPool(contextLogger);
        }

        return genericReferencedObjectPool;
    }

    public static ReferencedObject<GraalContext> borrowContext() {
        return getGraalContextPoolForHandler().borrowObject().orElseThrow(RuntimeException::new);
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
