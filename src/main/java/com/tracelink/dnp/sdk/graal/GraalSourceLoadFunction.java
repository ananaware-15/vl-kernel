package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import java.io.File;
import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Map;

public class GraalSourceLoadFunction implements GraalFunction<Object, Value> {

    private final Context context;
    private final ESModuleIO io;
    private final Map<String, Object> writeFileLock;
    private final Map<String, Source> builtSources;
    private final Map<String, String> buildOptions;
    private final ContextLogger logger;
    private final boolean skipFileWrite;
    private final String deployedAtDir;
    private final String deployedAtCacheDir;

    GraalSourceLoadFunction(Context context,
                            ESModuleIO io,
                            Map<String, Object> writeFileLock,
                            Map<String, Source> builtSources,
                            Map<String, String> buildOptions,
                            String deployedAt,
                            ContextLogger logger) {

        this.context = context;
        this.io = io;
        this.writeFileLock = writeFileLock;
        this.builtSources = builtSources;
        this.buildOptions = buildOptions;
        this.logger = logger;

        this.skipFileWrite = MapUtils.getBoolean(buildOptions,
                GraalEngine.ContextBuildOption.SKIP_FILE_WRITE,
                false);

        String[] deployedAtParts = deployedAt.split("/");
        this.deployedAtDir = deployedAtParts[deployedAtParts.length - 1];
        this.deployedAtCacheDir = deployedAtDir + "__cache";
    }

    @SuppressWarnings("rawtypes")
    @Override
    @HostAccess.Export
    public Value apply(Object value) {
        try {
            final Source source;

            if (value instanceof String) {
                // a path or url in string format
                try {
                    // try to parse as URL
                    return apply(new URL((String) value));
                } catch (MalformedURLException murle) {
                    // on failure fallback to file
                    return apply(new File((String) value));
                }
            } else if (value instanceof URL) {
                // a url
                source = Source.newBuilder(JsUtils.LANG, (URL) value).build();
            } else if (value instanceof File) {
                // a local file
                source = Source.newBuilder(JsUtils.LANG, (File) value).build();
            } else if (value instanceof Map) {
                // a json document
                final String script = (String) ((Map) value).get("script");
                // might be optional
                final String name = (String) ((Map) value).get("name");

                if (StringUtils.isEmpty(name) || JsUtils.CODE_NAME.equals(name) || skipFileWrite) {
                    String sourceName = StringUtils.defaultIfEmpty(name, "<module-wrapper");
                    source = Source.newBuilder(JsUtils.LANG, script, sourceName).cached(false).build();
                } else {
                    final URI uri;
                    if (name.charAt(0) != '/') {
                        // relative uri
                        uri = new File(io.getCwd(), name).toURI();
                    } else {
                        // absolute uri
                        uri = new File(name).toURI();
                    }

                    // Write script contents to a temp file
                    // Passing the File object to the Graal Source give a better debug experience as it will
                    // update the debug window with new code as soon as it is detected
                    Path tempFilePath = Path.of(uri.getPath().replace(deployedAtDir, deployedAtCacheDir));
                    File tempFile = tempFilePath.toFile();

                    String tempFilePathStr = tempFilePath.toString();
                    String contentType = tempFilePathStr.endsWith(".mjs")
                            ? "application/javascript+module"
                            : "application/javascript";

                    // If hot reload is enabled we want to disable hot reload for anything in
                    // node_modules unless it is a TraceLink module
                    boolean hotReload = MapUtils.getBoolean(buildOptions,
                            GraalEngine.ContextBuildOption.ENABLE_HOT_RELOAD,
                            false)
                            && (!tempFilePathStr.contains("/node_modules/")
                            || tempFilePathStr.contains("/node_modules/@tracelink/"));

                    synchronized (writeFileLock.computeIfAbsent(tempFilePathStr, ign -> new Object())) {
                        if (!tempFile.exists() || hotReload) {
                            Files.createDirectories(tempFilePath.getParent());
                            Files.writeString(tempFilePath,
                                    script,
                                    StandardCharsets.UTF_8,
                                    StandardOpenOption.CREATE,
                                    StandardOpenOption.WRITE,
                                    StandardOpenOption.TRUNCATE_EXISTING);
                        }

                        boolean exists = builtSources.containsKey(tempFilePathStr);
                        if (exists && !hotReload) {
                            source = builtSources.get(tempFilePathStr);
                        } else {
                            source = Try.of(() -> Source.newBuilder(JsUtils.LANG, tempFile)
                                    .mimeType(contentType)
                                    .name(uri.getPath())
                                    .build())
                                    .onFailure(ex -> logger.error("Failed to build Source object for ["
                                            + tempFilePathStr + "] replace=" + exists
                                            + " hotReload=" + hotReload, ex))
                                    .orElseThrow(RuntimeException::new);
                            builtSources.put(tempFilePathStr, source);
                        }
                    }
                }
            } else {
                throw new RuntimeException("TypeError: cannot load [" + value.getClass() + "]");
            }

            Value result = context.eval(source);
            if (result.isException()) {
                throw new RuntimeException(JsUtils.jsErrorToException(result));
            } else if (result.isNull()) {
                throw new RuntimeException("Unexpected null eval result");
            }

            return result;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
