package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.adminutils.test.annotations.HostExport;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.VertxHelper;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.mockito.Mockito;

import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class PolyglotTestBase {

    public static final Path BASE_ROOT_DIRECTORY = Path.of("target/test-classes").toAbsolutePath();
    public static final Path NPM_DIRECTORY = BASE_ROOT_DIRECTORY.resolve("node_modules");

    protected static Vertx vertx;
    protected final Path rootDirectory;
    protected ContextLogger logger;
    protected CachedFileSystem fileSystem;
    protected ModuleContext moduleContext;
    protected MetricRegistry metricRegistry;

    protected PolyglotTestBase(Path rootDirectory) {
        this.rootDirectory = rootDirectory;
    }

    @BeforeClass
    public static void beforePolyglotTestBase() {
        vertx = VertxHelper.init();
    }

    @AfterClass
    public static void afterPolyglotTestBase() {
        VertxHelper.close();
    }

    @Before
    public void beforeEach() {
        TestUtils.setupMicrometerMetrics();

        this.logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        this.fileSystem = Mockito.spy(new RestrictedFileSystem(logger, rootDirectory, NPM_DIRECTORY));

        Map<String, Object> config = Map.of("jsPoolOptions", Map.of("maxTotal", 5));
        this.moduleContext = ModuleContext.builder()
                .withAppName(getClass().getName())
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .withModuleName(getClass().getSimpleName())
                .withDeployedAt(rootDirectory.toString())
                .withConfigMap(config)
                .build();

        metricRegistry = new MetricRegistry(moduleContext);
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
                .withMetricRegistry(metricRegistry)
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
                .withMetricRegistry(metricRegistry)
                .build();
    }

    protected void close(AutoCloseable closeable) {
        Try.run(closeable::close)
                .onFailure(Throwable::printStackTrace);
    }
}
