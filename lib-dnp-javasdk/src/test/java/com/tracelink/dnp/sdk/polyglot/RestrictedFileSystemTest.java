package com.tracelink.dnp.sdk.polyglot;

import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Value;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.text.SimpleDateFormat;
import java.util.Arrays;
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

public class RestrictedFileSystemTest extends PolyglotTestBase {
    public RestrictedFileSystemTest() {
        super(BASE_ROOT_DIRECTORY.resolve("polyglot/filesystem"));
    }

    @Test
    public void testCacheFile() {
        List<Path> files = Arrays.asList(
                rootDirectory.resolve("main.js"),
                rootDirectory.resolve("worker.js"));
        files.forEach(this::testCacheFile);
    }

    private void testCacheFile(Path path) {
        CachedFile cacheFile = fileSystem.cacheFile(path, List.of());
        assertThat(cacheFile, is(notNullValue()));
        assertTrue(cacheFile.getPath().toFile().isFile());
        assertFalse(cacheFile.getExports().isEmpty());

        // Make sure the cached contents are properly converted
        try {
            String contents = Files.readString(cacheFile.getPath(), StandardCharsets.UTF_8);
            assertFalse(contents.contains("import "));
            assertTrue(contents.contains(" = require("));
        } catch (Throwable ex) {
            ex.printStackTrace();
            fail(ex.getMessage());
        }
    }

    @Test
    public void testNonCachedFile() {
        Path path = rootDirectory.resolve("data.json");
        CachedFile cacheFile = fileSystem.cacheFile(path, List.of());
        assertThat(cacheFile, is(notNullValue()));
        assertThat(cacheFile.getPath(), is(path));  // Not cached so path should be the same
        assertTrue(cacheFile.getExports().isEmpty());
    }

    @Test
    public void testJavaScriptImport() {
        try (Context context = PolyglotTestUtils.createContext(fileSystem)) {
            context.eval("js", "globalThis.module = {}");
            PolyglotSource source = createCachedSource("main.js");
            Value eval = context.eval(source.getSource());

            String id = uuid();
            Value result = eval.getMember("main").execute(id);
            Map<String, Object> resultMap = result.as(TypeLiterals.MAP_STRING_OBJECT);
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
