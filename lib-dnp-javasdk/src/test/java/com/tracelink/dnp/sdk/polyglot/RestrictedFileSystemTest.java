package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.TypeLiteral;
import org.graalvm.polyglot.Value;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class RestrictedFileSystemTest {
    private final Path rootDirectory = PolyglotTestUtils.ROOT_DIRECTORY.resolve("polyglot/filesystem");
    private CachedFileSystem fileSystem;

    @Before
    public void beforeEach() {
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        fileSystem = PolyglotTestUtils.createFileSystem(logger, rootDirectory);
    }

    @After
    public void afterEach() {
        fileSystem.clearCache();
    }

    @Test
    public void testCacheFile() throws IOException {
        Files.newDirectoryStream(rootDirectory).forEach(this::testCacheFile);
    }

    private void testCacheFile(Path path) {
        Path cacheFile = fileSystem.cacheFile(path, List.of());
        assertThat(cacheFile, is(notNullValue()));
        assertTrue(cacheFile.toFile().isFile());

        // Make sure the cached contents are properly converted
        try {
            String contents = Files.readString(cacheFile, StandardCharsets.UTF_8);
            assertFalse(contents.contains("import "));
            assertTrue(contents.contains(" = require("));
        } catch (Throwable ex) {
            ex.printStackTrace();
            fail(ex.getMessage());
        }
    }

    @Test
    public void testJavaScriptImport() {
        try (Context context = PolyglotTestUtils.createContext(fileSystem)) {
            context.eval("js", "globalThis.module = {}");
            Path file = rootDirectory.resolve("main.js");
            Path cacheFile = fileSystem.cacheFile(file, List.of());
            Source source = PolyglotTestUtils.createSource(cacheFile);
            Value eval = context.eval(source);

            String id = uuid();
            Value result = eval.getMember("main").execute(id);
            Map<String, Object> resultMap = result.as(new TypeLiteral<>() {});
            assertThat(resultMap.get("id"), is(id));
            assertTrue(resultMap.containsKey("message"));
            String message = resultMap.get("message").toString();
            assertTrue(message.contains("Work [" + id + "]"));

            String formattedDate = new SimpleDateFormat("E, dd MMM yyyy").format(new Date());
            assertTrue(message.contains(" started [" + formattedDate));

            System.out.println(message);
        } catch (Throwable e) {
            e.printStackTrace();
            fail(e.getMessage());
        }
    }
}
