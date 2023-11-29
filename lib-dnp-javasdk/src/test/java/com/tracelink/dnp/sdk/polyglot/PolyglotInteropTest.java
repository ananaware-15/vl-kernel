package com.tracelink.dnp.sdk.polyglot;

import com.google.common.base.Stopwatch;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.adminutils.test.annotations.HostExport;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.utils.ResourceUtils;
import org.graalvm.polyglot.Value;
import org.junit.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

public class PolyglotInteropTest extends PolyglotTestBase {

    public PolyglotInteropTest() {
        super(BASE_ROOT_DIRECTORY);
    }

    @Test
    public void testPerformance() {
        System.out.println("***** Running performance comparison...");

        // Run each language once to prime GraalVM
        Arrays.stream(Language.values()).forEach(this::testPerformance);

        // Run tests again and display results
        System.out.printf(">> %20s : %s\n", Language.JavaScriptLegacy, testPerformance(Language.JavaScriptLegacy));
        System.out.printf(">> %20s : %s\n", Language.JavaScript, testPerformance(Language.JavaScript));
    }

    private Map<String, Stopwatch> testPerformance(Language language) {
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        String json = ResourceUtils.loadResource("/data/tldb/response/dataModel.json", getClass());

        ModuleContext mc = ModuleContext.builder().withDeployedAt(rootDirectory.toString()).build();
        ModuleCollection.addItems(mc, metricRegistry);

        PolyglotEngine engine = PolyglotEngine.builder()
                .withLanguage(language)
                .withFileSystem(fileSystem)
                .withLogger(logger)
                .withVertx(vertx)
                .withModuleContext(mc)
                .withAllowAccess(Collections.singletonList(HostExport.class))
                .withDebugOptions(new EngineDebugOptions())
                .build();

        PolyglotContext ctx = engine.newContext();
        try {
            ctx.close();
        } catch (IOException e) {
            e.printStackTrace();
        }

        Stopwatch createContextStopwatch = Stopwatch.createUnstarted();
        Stopwatch createInteropStopwatch = Stopwatch.createUnstarted();
        Stopwatch toGuestObjectStopwatch = Stopwatch.createUnstarted();
        Stopwatch runStopwatch = Stopwatch.createStarted();
        for (int i = 0; i < 1000; i++) {
            createContextStopwatch.start();
            PolyglotContext context = engine.newContext();
            createContextStopwatch.stop();
            try (context) {
                createInteropStopwatch.start();
                PolyglotInterop interop = PolyglotInterop.builder()
                        .withLanguage(language)
                        .withLogger(logger)
                        .withContext(context)
                        .build();
                createInteropStopwatch.stop();

                for (int j = 0; j < 10; j++) {
                    toGuestObjectStopwatch.start();
                    Value value = interop.toGuestObject(json);
                    toGuestObjectStopwatch.stop();
                    assertThat(value, is(notNullValue()));
                }
            } catch (Exception ex) {
                ex.printStackTrace();
            }
        }
        runStopwatch.stop();

        return Map.of(
                "createContext", createContextStopwatch,
                "createInterop", createInteropStopwatch,
                "toGuestObject", toGuestObjectStopwatch,
                "fullRun", runStopwatch
        );
    }
}
