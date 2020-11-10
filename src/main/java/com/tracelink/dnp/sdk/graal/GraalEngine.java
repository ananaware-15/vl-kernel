package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJs;
import com.tracelink.dnp.sdk.graal.module.FilesystemFolder;
import com.tracelink.dnp.sdk.graal.module.Require;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.TlLogHandler;
import io.netty.buffer.Unpooled;
import io.vertx.core.buffer.Buffer;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Engine;
import org.graalvm.polyglot.EnvironmentAccess;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.PolyglotAccess;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.utils.ResourceUtils.loadResource;

public class GraalEngine {

    private final GraalVertx vertx;
    private final ContextLoggerJs loggerJs;
    private final HostAccess hostAccess;
    private final Engine engine;
    private final List<Source> polyfillScripts = Arrays.asList(
            //Setting all the polyfillScripts to internal so that they are not visible to external users when debugging
            Source.newBuilder(JsUtils.LANG,
                    loadResource("/js/polyfill/json.js"),
                    "/js/polyfill/json.js")
                    .internal(true)
                    .buildLiteral(),
            Source.newBuilder(JsUtils.LANG,
                    loadResource("/js/polyfill/global.js"),
                    "/js/polyfill/global.js")
                    .internal(true)
                    .buildLiteral(),
            Source.newBuilder(JsUtils.LANG,
                    loadResource("/js/polyfill/date.js"),
                    "/js/polyfill/date.js")
                    .internal(true)
                    .buildLiteral(),
            Source.newBuilder(JsUtils.LANG,
                    loadResource("/js/polyfill/console.js"),
                    "/js/polyfill/console.js")
                    .internal(true)
                    .buildLiteral(),
            Source.newBuilder(JsUtils.LANG,
                    loadResource("/js/polyfill/createPromise.js"),
                    "/js/polyfill/createPromise.js")
                    .internal(true)
                    .buildLiteral(),
            Source.newBuilder(JsUtils.LANG,
                    loadResource("/js/polyfill/javaToJsConversionUtil.js"),
                    "/js/polyfill/javaToJsConversionUtil.js")
                    .internal(true)
                    .buildLiteral(),
            Source.newBuilder(JsUtils.LANG,
                    loadResource("/js/polyfill/error/BadRequestError.js"),
                    "/js/polyfill/error/BadRequestError.js")
                    .internal(true)
                    .buildLiteral(),
            Source.newBuilder(JsUtils.LANG,
                    loadResource("/js/polyfill/error/NotFoundError.js"),
                    "/js/polyfill/error/NotFoundError.js")
                    .internal(true)
                    .buildLiteral()
    );

    /**
     * Construct a new GraalEngine.
     *
     * @param vertx         - Vertx instance
     * @param contextLogger - Logger to use for the engine itself
     */
    public GraalEngine(Vertx vertx, ContextLogger contextLogger) {
        this.vertx = new GraalVertx(vertx);
        this.loggerJs = new ContextLoggerJs(contextLogger);

        // cache common source lookups
        final Source error = Source.create("js", "Error");
        final Source arrayBuffer = Source.create("js", "ArrayBuffer");

        hostAccess = HostAccess.newBuilder(HostAccess.EXPLICIT)
                // map native JSON Object to Vert.x JSONObject
                .targetTypeMapping(
                        Map.class,
                        io.vertx.core.json.JsonObject.class, v -> {
                            final Value it = Value.asValue(v);
                            return it.hasMembers() && !it.hasArrayElements();
                        }, io.vertx.core.json.JsonObject::new)

                // map native JSON Array to Vert.x JSONArray
                .targetTypeMapping(
                        List.class,
                        io.vertx.core.json.JsonArray.class, v -> {
                            final Value it = Value.asValue(v);
                            return it.hasMembers() && it.hasArrayElements();
                        }, io.vertx.core.json.JsonArray::new)

                // Ensure Arrays are exposed as Set when the Java API is accepting Set
                .targetTypeMapping(List.class, Set.class, null, HashSet::new)
                // if a long is encountered just return it. This rule is to prevent the execution fall to the next rule.
                .targetTypeMapping(Long.class, Object.class, null, v -> v)
                // graal converts doubles in scientific format. In order to get them in the engineering format
                // we have to convert them to a BigDecimal and then invoke the doubleValue method.
                .targetTypeMapping(Double.class, Object.class, null, v -> BigDecimal.valueOf(v).doubleValue())

                // Create new ArrayList for JS lists, in case Java wishes to iterate over the list
                // using multiple threads (i.e. Observable.fromIterable)
                .targetTypeMapping(
                        List.class,
                        List.class, v -> {
                            final Value it = Value.asValue(v);
                            return it.hasMembers() && it.hasArrayElements();
                        }, ArrayList::new)

                // Ensure Arrays are exposed as List when the Java API is accepting Object
                .targetTypeMapping(
                        List.class,
                        Object.class, v -> {
                            final Value it = Value.asValue(v);
                            return it.hasMembers() && it.hasArrayElements();
                        }, v -> v)

                // map native buffer to Vert.x Buffer
                .targetTypeMapping(
                        Value.class,
                        Buffer.class,
                        // ensure that the type really matches
                        v -> isScriptObject(v) && Context.getCurrent().eval(arrayBuffer).isMetaInstance(v),
                        v -> {
                            if (v.hasMember("nioByteBuffer")) {
                                return Buffer.buffer(Unpooled.wrappedBuffer(v.getMember("nioByteBuffer")
                                        .as(ByteBuffer.class)));
                            } else {
                                // this is a raw ArrayBuffer
                                throw new ClassCastException("Cannot cast ArrayBuffer(without j.n.ByteBuffer)");
                            }
                        })

                // map native js typed array to Vert.x Buffer
                .targetTypeMapping(
                        Value.class,
                        Buffer.class,
                        // ensure that the type really matches
                        v -> isScriptObject(v) && v.hasArrayElements(),
                        v -> {
                            byte[] bytes = new byte[(int) v.getArraySize()];
                            for (int i = 0; i < v.getArraySize(); ++i) {
                                Value element = v.getArrayElement(i);
                                bytes[i] = element.asByte();
                            }
                            return Buffer.buffer(Unpooled.wrappedBuffer(bytes));
                        })

                // map native Error Object to Throwable
                .targetTypeMapping(
                        Value.class,
                        Throwable.class,
                        v -> isScriptObject(v) && Context.getCurrent().eval(error).isMetaInstance(v),
                        v -> {
                            // an error has 2 fields: name + message
                            final String nameField = v.getMember("name").asString();
                            final String messageField = v.getMember("message").asString();
                            // empty message fields usually it JS prints the name field
                            final Throwable t = new Throwable("".equals(messageField) ? nameField : messageField);
                            // the stacktrace for JS is a single string and we need to parse it back to a Java
                            // friendly way
                            if (v.hasMember("stack")) {
                                String stack = v.getMember("stack").asString();
                                String[] sel = stack.split("\n");
                                StackTraceElement[] elements = new StackTraceElement[sel.length - 1];
                                for (int i = 1; i < sel.length; i++) {
                                    elements[i - 1] = parseStrackTraceElement(sel[i]);
                                }
                                t.setStackTrace(elements);
                            }

                            return t;
                        })
                .build();

        final var logHandler = new TlLogHandler(contextLogger);
        engine = Engine.newBuilder()
                .logHandler(logHandler)
                .build();
    }

    /**
     * Create a new Context.
     *
     * @param buildOptions - Additional options for the context builder
     * @param deployedAt   - Location where the module is deployed, to determine the root folder directory
     * @return New Graal Context
     */
    public GraalContext newContext(Map<String, String> buildOptions, String deployedAt) {
        final List<String> allowedClasses = Arrays.asList(
                "java.lang.System",
                "java.time.Instant",
                "io.vertx.core.json.Json",
                "io.vertx.core.json.JsonArray",
                "io.vertx.core.json.JsonObject");

        final Context.Builder builder = Context.newBuilder(JsUtils.LANG)
                .allowCreateProcess(false)
                .allowCreateThread(false)
                .allowIO(true)
                .allowNativeAccess(false)
                .allowEnvironmentAccess(EnvironmentAccess.NONE)
                .allowHostAccess(hostAccess)
                .allowPolyglotAccess(PolyglotAccess.ALL)
                .allowHostClassLoading(false)
                .allowHostClassLookup(allowedClasses::contains)
                .option("js.intl-402", "true");

        // When the "inspect" option is used Graal requires the Context to be on its own dedicated Engine
        String keyword = "inspect";
        String prefix = keyword + ".";
        List<String> inspectOptionsKeys = Optional.ofNullable(buildOptions)
                .map(options -> options.keySet().stream()
                        .filter(key -> key.equals(keyword) || key.startsWith(prefix))
                        .collect(Collectors.toList()))
                .orElse(null);

        if (CollectionUtils.isEmpty(inspectOptionsKeys)) {
            builder.engine(engine);
        } else {
            Engine.Builder debuggingEngineBuilder = Engine.newBuilder().logHandler(new TlLogHandler(this.loggerJs));
            //The inspect options apply only to the engine not the context itself.
            inspectOptionsKeys.forEach(key -> debuggingEngineBuilder.option(key, buildOptions.remove(key)));
            builder.engine(debuggingEngineBuilder.build());
        }

        // allow specifying the custom ecma version
        builder.option("js.ecmascript-version", System.getProperty("js.ecmascript-version", "2019"));

        // Set any custom options
        Optional.ofNullable(buildOptions)
                .ifPresent(bo -> bo.forEach(builder::option));

        Context context = builder.build();
        var bindings = context.getBindings(JsUtils.LANG);

        // Remove specific features that we don't want to expose
        for (String identifier : Arrays.asList("exit", "quit", "Packages", "java", "javafx", "javax", "org", "edu")) {
            bindings.removeMember(identifier);
        }

        // Configure Require function
        // The resulting folder is rooted at the path you specified, and JavaScript code won't be able to "escape"
        // that root by using ../../...
        // In other words, it behaves as is the root folder was the root of the filesystem.
        loggerJs.debug("Setting root directory to {}", deployedAt);
        var fileSystemFolder = FilesystemFolder.create(deployedAt);
        Require.enable(context, fileSystemFolder, loggerJs);

        // Override the default load function to allow proper mapping of file for debugging
        bindings.putMember("load", new Function<Object, Value>() {
            @Override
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
                        source = Source.newBuilder("js", (URL) value).build();
                    } else if (value instanceof File) {
                        // a local file
                        source = Source.newBuilder("js", (File) value).build();
                    } else if (value instanceof Map) {
                        // a json document
                        final CharSequence script = (CharSequence) ((Map) value).get("script");
                        // might be optional
                        final CharSequence name = (CharSequence) ((Map) value).get("name");

                        if (name != null && name.length() > 0) {
                            String path = fileSystemFolder.getFile(name.toString());
                            if (StringUtils.isNotEmpty(path)) {
                                final URI uri = new URI(path);
                                source = Source.newBuilder("js", script, uri.getPath()).uri(uri).build();
                            } else {
                                source = null;
                            }
                        } else {
                            source = Source.newBuilder("js", script, "<module-wrapper>").cached(false).build();
                        }
                    } else {
                        source = null;
                    }

                    if (source == null) {
                        throw new RuntimeException("TypeError: cannot load [" + value.getClass() + "]");
                    }

                    return context.eval(source);
                } catch (IOException | URISyntaxException e) {
                    throw new RuntimeException(e);
                }
            }
        });

        // Load default scripts into the context
        bindings.putMember("vertx", vertx);
        bindings.putMember("log", loggerJs);
        polyfillScripts.forEach(context::eval);
        bindings.removeMember("vertx");

        return new GraalContext(context);
    }

    /**
     * Is script like object.
     *
     * @param value the value to consider
     * @return true for non null, unknown shape and not Proxy
     */
    private static boolean isScriptObject(Value value) {
        return
                // nullability
                !value.isNull()
                        // primitives
                        && !value.isNumber()
                        && !value.isBoolean()
                        && !value.isString()
                        && !value.isDate()
                        && !value.isTime()
                        && !value.isTimeZone()
                        && !value.isDuration()
                        && !value.isInstant()
                        // exceptions
                        && !value.isException()
                        // rest
                        && !value.isNativePointer()
                        && !value.isHostObject()
                        // meta
                        && !value.isMetaObject();
    }

    private static final Pattern STACKTRACE = Pattern.compile("at (<.+?> )?\\(?(.+?):(\\d+)(:\\d+)?\\)?");

    private static StackTraceElement parseStrackTraceElement(String element) {
        String methodName = null;
        String filename = "";
        int lineNumber = 0;

        if (element != null) {
            final Matcher matcher = STACKTRACE.matcher(element);
            if (matcher.find()) {
                methodName = matcher.group(1);
                filename = matcher.group(2);
                try {
                    lineNumber = Integer.parseInt(matcher.group(3));
                } catch (NumberFormatException e) {
                    // we couldn't parse it...
                    lineNumber = -1;
                }
            }
        }
        return new StackTraceElement("<async>", methodName == null ? "<error>" : methodName, filename, lineNumber);
    }
}
