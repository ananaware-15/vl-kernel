package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;
import com.tracelink.dnp.refcount.ReferenceCountedObjectFactory;
import com.tracelink.dnp.refcount.pooled.PooledReferenceCountedObjectFactoryBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotEngine;
import com.tracelink.dnp.sdk.polyglot.RestrictedFileSystem;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.testutils.annotations.HostExport;
import io.vertx.core.Handler;
import io.vertx.core.file.FileSystem;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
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
    private static ReferenceCountedObjectFactory<PolyglotContext> referencedObjectFactory = null;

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

    public static void initContextPool(ContextLogger logger) {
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

        referencedObjectFactory = PooledReferenceCountedObjectFactoryBuilder.<PolyglotContext>builder()
                .withName("unit-test")
                .withLogger(logger)
                .withMetricRegistry(metricRegistry)
                .withObjectFactory(engine::newContext)
                .withMaxTotal(1000)
                .build();
    }

    public static ReferenceCountedObjectFactory<PolyglotContext> getContextPool() {
        if (referencedObjectFactory == null) {
            initContextPool(contextLogger);
        }

        return referencedObjectFactory;
    }

    public static ReferenceCountedEnvelope<PolyglotContext> borrowContext() {
        return getContextPool().createObject(contextLogger).orElseThrow(RuntimeException::new);
    }

    public static void testPoolEmpty() {
        if (referencedObjectFactory != null) {
            var stats = referencedObjectFactory.getStats();
            contextLogger.info("Test complete, Graal context pool stats: " + Json.encode(stats));
            assertThat(stats.get("numActive"), is(0));
            assertThat(stats.get("numIdle"), is(0));
            assertThat(stats.get("createdCount"), is(stats.get("destroyedCount")));
            assertThat(stats.get("borrowedCount"), is(stats.get("returnedCount")));
        }
    }
}
