package com.tracelink.dnp.sdk.polyglot.largefileimport;

import com.oracle.truffle.js.runtime.JSContextOptions;
import com.tracelink.dnp.sdk.polyglot.AbstractPolyglotEngine;
import com.tracelink.dnp.sdk.polyglot.DnpGuestContext;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotEngine;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Engine;
import org.graalvm.polyglot.EnvironmentAccess;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.PolyglotAccess;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import java.lang.reflect.Field;
import java.util.Map;

import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.FILE_SYSTEM;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.LOGGER;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.MAIN_SOURCE_PATH;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.METRIC_REGISTRY;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.ROOT;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.VERTX;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.baseline;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.diff;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Constants.FUNCTION_NAME;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Constants.RUN_COUNT;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Constants.WARMUP_COUNT;

public class DirectTester implements LargeFileImportTester {

    private final TestType testType;

    DirectTester(TestType testType) {
        this.testType = testType;
    }

    @Override
    public String name() {
        return getClass().getSimpleName() + "_" + testType;
    }

    public void run() {
        boolean pureGraal = testType == TestType.DIRECT_GRAAL;
        try (PolyglotEngine polyglotEngine = PolyglotEngine.builder()
                .withFileSystem(FILE_SYSTEM)
                .withLanguage(Language.JavaScript)
                .withLogger(LOGGER)
                .withMetricRegistry(METRIC_REGISTRY)
                .withVertx(VERTX)
                .build()) {

            PolyglotSource polyglotSource = PolyglotSource.builder()
                    .withLanguage(Language.JavaScript)
                    .withPath(MAIN_SOURCE_PATH)
                    .build();

            baseline();
            for (int i = 0; i < WARMUP_COUNT; i++) {
                runTestDirectIteration(pureGraal, polyglotEngine, polyglotSource);
            }
            diff();
            baseline();

            for (int i = 0; i < RUN_COUNT; i++) {
                runTestDirectIteration(pureGraal, polyglotEngine, polyglotSource);
            }
            diff();
        }
    }

    private void runTestDirectIteration(boolean pureGraal,
                                        PolyglotEngine polyglotEngine,
                                        PolyglotSource polyglotSource) {
        DnpGuestContext guestContext = new GuestContext(LOGGER);
        if (pureGraal) {
            Engine engine = getInternalEngine(polyglotEngine);
            Source source = polyglotSource.getSource();
            try (Context context = createGraalContext(engine)) {
                Value func = context.eval(source).getMember(FUNCTION_NAME);
                Value result = func.execute(guestContext);
                assert result != null;
            }
        } else {
            try (PolyglotContext context = polyglotEngine.newContext()) {
                context.enter();
                Value result = context.execute(polyglotSource, FUNCTION_NAME, guestContext).get();
                context.leave();
                assert result != null;
            } catch (Exception ex) {
                throw new RuntimeException(ex);
            }
        }
    }

    private static Engine getInternalEngine(PolyglotEngine engine) {
        try {
            Field field = AbstractPolyglotEngine.class.getDeclaredField("engine");
            field.setAccessible(true);
            return (Engine) field.get(engine);
        } catch (Exception ex) {
            throw new RuntimeException(ex);
        }
    }

    private Context createGraalContext(Engine engine) {
        Map<String, String> options = Map.of(
                JSContextOptions.INTL_402_NAME, Boolean.TRUE.toString(),
                JSContextOptions.FOREIGN_OBJECT_PROTOTYPE_NAME, Boolean.TRUE.toString(),
                JSContextOptions.ESM_EVAL_RETURNS_EXPORTS_NAME, Boolean.TRUE.toString(),
                JSContextOptions.COMMONJS_REQUIRE_NAME, Boolean.TRUE.toString(),
                JSContextOptions.COMMONJS_REQUIRE_CWD_NAME, ROOT.toString()
        );

        return Context.newBuilder("js")
                .allowCreateProcess(false)
                .allowCreateThread(false)
                .allowIO(true)
                .allowNativeAccess(false)
                .allowEnvironmentAccess(EnvironmentAccess.NONE)
                .allowExperimentalOptions(true)
                .allowHostAccess(HostAccess.EXPLICIT)
                .allowPolyglotAccess(PolyglotAccess.ALL)
                .allowHostClassLoading(false)
                .options(options)
                .engine(engine)
                .fileSystem(FILE_SYSTEM)
                .build();
    }
}
