package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.adminutils.test.annotations.HostExport;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import org.junit.After;
import org.junit.Before;
import org.mockito.Mockito;

import java.nio.file.Path;
import java.util.Collections;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

public class PolyglotTestBase {

    public static final Path BASE_ROOT_DIRECTORY = Path.of("target/test-classes").toAbsolutePath();
    public static final Path NPM_DIRECTORY = BASE_ROOT_DIRECTORY.resolve("node_modules");

    protected final Path rootDirectory;
    protected ContextLogger logger;
    protected CachedFileSystem fileSystem;
    protected Vertx vertx;
    protected ModuleContext moduleContext;

    protected PolyglotTestBase(Path rootDirectory) {
        this.rootDirectory = rootDirectory;
    }

    @Before
    public void beforeEach() {
        this.logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        this.fileSystem = Mockito.spy(new RestrictedFileSystem(logger, rootDirectory, NPM_DIRECTORY));

        EventBus eventBus = Mockito.mock(EventBus.class);
        Mockito.when(eventBus.unregisterCodec(anyString())).thenReturn(eventBus);
        Mockito.when(eventBus.registerCodec(any())).thenReturn(eventBus);

        this.vertx = Mockito.mock(Vertx.class);
        Mockito.when(vertx.eventBus()).thenReturn(eventBus);

        this.moduleContext = ModuleContext.builder()
                .withAppName(getClass().getName())
                .withModuleName(getClass().getSimpleName())
                .withDeployedAt(rootDirectory.toString())
                .build();

        MetricRegistry metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext, metricRegistry);
    }

    @After
    public void afterEach() {
        fileSystem.clearCache();
        ModuleCollection.removeAll(moduleContext);
    }

    protected PolyglotEngine createEngine() {
        return PolyglotEngine.builder()
                .withLanguage(Language.JavaScript)
                .withFileSystem(fileSystem)
                .withLogger(logger)
                .withVertx(vertx)
                .withAllowAccess(Collections.singletonList(HostExport.class))
                .build();
    }

    protected PolyglotSource createSource(Path file) {
        return PolyglotSource.builder()
                .withLanguage(Language.JavaScript)
                .withPath(file)
                .build();
    }

    protected PolyglotSource createCachedSource(String file) {
        return createCachedSource(rootDirectory.resolve(file));
    }

    protected PolyglotSource createCachedSource(Path file) {
        Path cacheFile = fileSystem.cacheFile(file, Collections.emptyList()).getPath();
        return createSource(cacheFile);
    }

    protected PolyglotExecutor createExecutor() {
        return PolyglotExecutor.builder()
                .withLanguage(Language.JavaScript)
                .withModuleContext(moduleContext)
                .build();
    }

    protected void close(AutoCloseable closeable) {
        Try.run(closeable::close)
                .onFailure(Throwable::printStackTrace);
    }
}
