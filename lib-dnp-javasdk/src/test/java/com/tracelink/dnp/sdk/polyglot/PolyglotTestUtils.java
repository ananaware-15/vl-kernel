package com.tracelink.dnp.sdk.polyglot;

import com.oracle.truffle.js.runtime.JSContextOptions;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.io.FileSystem;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;

public class PolyglotTestUtils {

    public static final Path ROOT_DIRECTORY = Path.of("target/test-classes").toAbsolutePath();
    public static final Path NPM_DIRECTORY = ROOT_DIRECTORY.resolve("node_modules");

    public static RestrictedFileSystem createFileSystem(ContextLogger logger, Path rootDirectory) {
        return new RestrictedFileSystem(logger, rootDirectory, NPM_DIRECTORY);
    }

    public static Context createContext(FileSystem fileSystem) {
        Map<String, String> options = Map.of(
                JSContextOptions.ESM_EVAL_RETURNS_EXPORTS_NAME, Boolean.TRUE.toString(),
                JSContextOptions.COMMONJS_REQUIRE_NAME, Boolean.TRUE.toString(),
                JSContextOptions.COMMONJS_REQUIRE_CWD_NAME, NPM_DIRECTORY.toString()
        );

        return Context.newBuilder(Language.JavaScript.id())
                .allowIO(true)
                .allowExperimentalOptions(true)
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
