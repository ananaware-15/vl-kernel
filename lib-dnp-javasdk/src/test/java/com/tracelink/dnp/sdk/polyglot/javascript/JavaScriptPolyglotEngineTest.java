package com.tracelink.dnp.sdk.polyglot.javascript;

import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotEngine;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.polyglot.PolyglotTestBase;
import com.tracelink.dnp.sdk.polyglot.TypeLiterals;
import org.graalvm.polyglot.Value;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.nio.file.Path;
import java.text.SimpleDateFormat;
import java.util.Collections;
import java.util.Date;
import java.util.Map;
import java.util.Optional;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class JavaScriptPolyglotEngineTest extends PolyglotTestBase {

    private PolyglotEngine engine;

    public JavaScriptPolyglotEngineTest() {
        super(BASE_ROOT_DIRECTORY.resolve("polyglot/filesystem"));
    }

    @Before
    public void beforeEach() {
        super.beforeEach();

        engine = createEngine();
    }

    @After
    public void afterEach() {
        Optional.ofNullable(engine).ifPresent(PolyglotEngine::close);
    }

    @Test
    public void testNewContext() {
        // Create a new context
        try (PolyglotContext context = engine.newContext(logger)) {
            assertThat(context, is(notNullValue()));

            // Try to use the context
            Path cacheFile = fileSystem.cacheFile(rootDirectory.resolve("main.js"), Collections.emptyList());
            PolyglotSource source = createSource(cacheFile);

            String id = uuid();
            Value result = context.execute(source, "main", id).orElseThrow(ex -> ex);

            Map<String, Object> resultMap = result.as(TypeLiterals.MAP_STRING_OBJECT);
            assertThat(resultMap.get("id"), is(id));
            assertTrue(resultMap.containsKey("message"));
            String message = resultMap.get("message").toString();
            assertTrue(message.contains("Work [" + id + "]"));

            String formattedDate = new SimpleDateFormat("E, dd MMM yyyy").format(new Date());
            assertTrue(message.contains(" started [" + formattedDate));
        } catch (Throwable ex) {
            ex.printStackTrace();
            fail(ex.getMessage());
        }
    }
}
