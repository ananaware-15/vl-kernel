package com.tracelink.dnp.sdk.polyglot.largefileimport;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.polyglot.CachedFileSystem;
import com.tracelink.dnp.sdk.polyglot.RestrictedFileSystem;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.vertx.reactivex.core.Vertx;

import java.io.IOException;
import java.nio.file.Path;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class Common {

    static final Vertx VERTX = Vertx.vertx();
    static final Path ROOT =
            Path.of("./target/largefileimport").toAbsolutePath().normalize();

    static final ContextLogger LOGGER;
    static final CachedFileSystem FILE_SYSTEM;
    static final MetricRegistry METRIC_REGISTRY;
    static final ModuleContext MODULE_CONTEXT;
    static final Path MAIN_SOURCE_PATH;

    static {
        LOGGER = UnitTestUtils.createUnitTestLogger(MainIT.class);
        FILE_SYSTEM = new RestrictedFileSystem(LOGGER, ROOT);
        METRIC_REGISTRY = new MetricRegistry();
        MODULE_CONTEXT = ModuleContext.builder()
                .withAppName("LargeFileImportTest")
                .withApplicationId(uuid())
                .withBuildName("1.0.0")
                .withManifestId(uuid())
                .withModuleName(MainIT.class.getSimpleName())
                .withProjectId(uuid())
                .withDeployedAt(ROOT.toString())
                .build();
        MAIN_SOURCE_PATH = ROOT.resolve("main.js");
    }

    static void cleanup() {
        METRIC_REGISTRY.close();
        VERTX.close();
    }

    static void baseline() {
        memInfo("baseline");
    }

    static void diff() {
        memInfo("summary.diff");
    }

    private static void memInfo(String command) {
        try {
            Process process = new ProcessBuilder("jcmd",
                    Long.toString(ProcessHandle.current().pid()),
                    "VM.native_memory",
                    command).inheritIO().start();
            int res = process.waitFor();
            assert res == 0;
        } catch (InterruptedException | IOException e) {
            throw new RuntimeException(e);
        }
    }
}
