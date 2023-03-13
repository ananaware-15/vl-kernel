package com.tracelink.dnp.sdk.polyglot;

import com.oracle.truffle.js.runtime.JSContextOptions;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.io.FileSystem;

import java.io.OutputStream;
import java.nio.file.Path;
import java.util.Map;

public class PolyglotTestUtils {

    private static final Path ROOT_DIRECTORY = Path.of("target/test-classes").toAbsolutePath();
    private static final Path NPM_DIRECTORY = ROOT_DIRECTORY.resolve("node_modules");

    public static Context createContext(FileSystem fileSystem) {
        return createContext(fileSystem, System.out);
    }

    public static Context createContext(FileSystem fileSystem, OutputStream out) {
        Map<String, String> options = Map.of(
                JSContextOptions.ESM_EVAL_RETURNS_EXPORTS_NAME, Boolean.TRUE.toString(),
                JSContextOptions.COMMONJS_REQUIRE_NAME, Boolean.TRUE.toString(),
                JSContextOptions.COMMONJS_REQUIRE_CWD_NAME, NPM_DIRECTORY.toString(),
                JSContextOptions.CONSOLE_NAME, Boolean.TRUE.toString(),
                JSContextOptions.INTEROP_COMPLETE_PROMISES_NAME, Boolean.FALSE.toString()
        );

        return Context.newBuilder(Language.JavaScript.id())
                .allowIO(true)
                .allowExperimentalOptions(true)
                .allowHostAccess(HostAccess.EXPLICIT)
                .out(out)
                .err(out)
                .options(options)
                .fileSystem(fileSystem)
                .build();
    }

    public static Source createSource(Path file) throws IOException {
        return Source.newBuilder(Language.JavaScript.id(), file.toFile())
                .mimeType("application/javascript")
                .build();
    }
}
