package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import org.junit.After;
import org.junit.Before;
import org.mockito.Mockito;

import java.nio.file.Path;

public class PolyglotTestBase {

    public static final Path BASE_ROOT_DIRECTORY = Path.of("target/test-classes").toAbsolutePath();
    public static final Path NPM_DIRECTORY = BASE_ROOT_DIRECTORY.resolve("node_modules");

    protected final Path rootDirectory;
    protected ContextLogger logger;
    protected CachedFileSystem fileSystem;

    protected PolyglotTestBase(Path rootDirectory) {
        this.rootDirectory = rootDirectory;
    }

    @Before
    public void beforeEach() {
        this.logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        this.fileSystem = Mockito.spy(new RestrictedFileSystem(logger, rootDirectory, NPM_DIRECTORY));
    }

    @After
    public void afterEach() {
        fileSystem.clearCache();
    }

    protected PolyglotSource createSource(Path file) {
        return PolyglotSource.builder()
                .withLanguage(Language.JavaScript)
                .withPath(file)
                .build();
    }
}
