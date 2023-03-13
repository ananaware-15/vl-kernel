package com.tracelink.dnp.sdk.polyglot.javascript;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJs;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotEngine;
import com.tracelink.dnp.sdk.polyglot.PolyglotExecutor;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.polyglot.PolyglotTestBase;
import com.tracelink.dnp.sdk.polyglot.annotations.PolyglotHostObject;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.graalvm.polyglot.HostAccess;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.nio.file.Path;
import java.util.Collections;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;

public class JavaScriptExecutorTest extends PolyglotTestBase {

    private static final String FUNC = "handleEvent";

    public JavaScriptExecutorTest() {
        super(BASE_ROOT_DIRECTORY.resolve("polyglot/executor"));
    }

    @Test
    public void testSimple() {
        Path file = fileSystem.cacheFile(rootDirectory.resolve("simple.js"), Collections.singletonList("handleEvent"));

        try (PolyglotEngine engine = createEngine()) {
            try (PolyglotContext context = engine.newContext(logger)) {
                PolyglotSource source = createSource(file);
                PolyglotExecutor executor = createExecutor();

                TestContext testContext = new TestContext(logger);
                TestEvent testEvent = new TestEvent("testSimple");
                executor.execute(context, source, logger, 0, FUNC, testContext, testEvent)
                        .flatMap(resp -> Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).toSingle())
                        .map(resp -> {
                            assertThat(resp.get("id"), is(testEvent.getId()));
                            assertThat(resp.get("name"), is(testEvent.getName()));
                            return resp;
                        })
                        .test()
                        .awaitCount(1)
                        .assertNoErrors();

                ArgumentCaptor<String> debugMsg = ArgumentCaptor.forClass(String.class);
                Mockito.verify(logger).debug(debugMsg.capture());
                assertThat(debugMsg.getValue(),
                        is(String.format("*** Enter handleEvent: {\"id\":\"%s\",\"name\":\"%s\"}",
                                testEvent.getId(), testEvent.getName())));
            }
        } catch (Exception ex) {
            ex.printStackTrace();
            fail(ex.getMessage());
        }
    }

    @PolyglotHostObject
    public static class TestContext {

        private final ContextLogger logger;

        TestContext(ContextLogger logger) {
            this.logger = new ContextLoggerJs(logger);
        }

        @HostAccess.Export
        public ContextLogger log() {
            return logger;
        }
    }

    public static class TestEvent {

        private final String id;
        private final String name;

        TestEvent(String name) {
            this.id = uuid();
            this.name = name;
        }

        public String getId() {
            return id;
        }

        public String getName() {
            return name;
        }
    }
}
