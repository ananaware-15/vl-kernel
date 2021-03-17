package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJs;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.TlLogHandler;
import com.tracelink.dnp.utils.functional.Try;
import io.netty.buffer.Unpooled;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.collections4.MapUtils;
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
import java.lang.annotation.Annotation;
import java.math.BigDecimal;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.utils.ResourceUtils.loadResource;

public class GraalEngine {

    private static final ConcurrentMap<String, EventBus> INSTALLED_CODECS = Maps.newConcurrentMap();

    private final GraalVertx vertx;
    private final ContextLoggerJs loggerJs;
    private final HostAccess hostAccess;
    private final Engine engine;
    // lazy install the codec
    private final AtomicBoolean codecInstalled = new AtomicBoolean(false);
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
                    loadResource("/js/polyfill/uuid.js"),
                    "/js/polyfill/uuid.js")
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

    @FunctionalInterface
    public interface GraalConsumer<T> {

        /**
         * Performs this operation on the given argument.
         *
         * @param value the input argument
         */
        @HostAccess.Export
        void accept(T value);

        /**
         * Returns a composed {@code Consumer} that performs, in sequence, this
         * operation followed by the {@code after} operation. If performing either
         * operation throws an exception, it is relayed to the caller of the
         * composed operation.  If performing this operation throws an exception,
         * the {@code after} operation will not be performed.
         *
         * @param after the operation to perform after this operation
         * @return a composed {@code Consumer} that performs in sequence this operation followed by the {@code after}
         *         operation
         * @throws NullPointerException if {@code after} is null
         */
        default java.util.function.Consumer<T> andThen(java.util.function.Consumer<? super T> after) {
            Objects.requireNonNull(after);
            return (T value) -> {
                accept(value);
                after.accept(value);
            };
        }
    }

    @FunctionalInterface
    public interface GraalFunction<T, R> {

        /**
         * Applies this function to the given argument.
         *
         * @param value the function argument
         * @return the function result
         */
        @HostAccess.Export
        R apply(T value);

        /**
         * Returns a composed function that first applies the {@code before}
         * function to its input, and then applies this function to the result.
         * If evaluation of either function throws an exception, it is relayed to
         * the caller of the composed function.
         *
         * @param <V>    the type of input to the {@code before} function, and to the
         *               composed function
         * @param before the function to apply before this function is applied
         * @return a composed function that first applies the {@code before} function and then applies this function
         * @throws NullPointerException if before is null
         */
        default <V> GraalFunction<V, R> compose(GraalFunction<? super V, ? extends T> before) {
            Objects.requireNonNull(before);
            return (V value) -> apply(before.apply(value));
        }

        /**
         * Returns a composed function that first applies this function to
         * its input, and then applies the {@code after} function to the result.
         * If evaluation of either function throws an exception, it is relayed to
         * the caller of the composed function.
         *
         * @param <V>   the type of output of the {@code after} function, and of the
         *              composed function
         * @param after the function to apply after this function is applied
         * @return a composed function that first applies this function and then applies the {@code after} function
         * @throws NullPointerException if after is null
         */
        default <V> GraalFunction<T, V> andThen(GraalFunction<? super R, ? extends V> after) {
            Objects.requireNonNull(after);
            return (T value) -> after.apply(apply(value));
        }

        /**
         * Returns a function that always returns its input argument.
         *
         * @param <T> the type of the input and output objects to the function
         * @return a function that always returns its input argument
         */
        static <T> GraalFunction<T, T> identity() {
            return value -> value;
        }
    }

    /**
     * Construct a new GraalEngine.
     *
     * @param vertx         - Vertx instance
     * @param contextLogger - Logger to use for the engine itself
     */
    public GraalEngine(Vertx vertx, ContextLogger contextLogger) {
        this(vertx, contextLogger, null, null);
    }

    /**
     * Construct a new GraalEngine.
     *
     * @param vertx         - Vertx instance
     * @param contextLogger - Logger to use for the engine itself
     * @param allowAccess   - List of annotation classes to mark methods as allowed access to JavaScript
     */
    public GraalEngine(Vertx vertx, ContextLogger contextLogger, List<Class<? extends Annotation>> allowAccess) {
        this(vertx, contextLogger, allowAccess, null);
    }

    /**
     * Construct a new GraalEngine.
     *
     * @param vertx         - Vertx instance
     * @param contextLogger - Logger to use for the engine itself
     * @param debugOptions  - Debug options
     */
    public GraalEngine(Vertx vertx, ContextLogger contextLogger, Map<String, String> debugOptions) {
        this(vertx, contextLogger, null, debugOptions);
    }

    /**
     * Construct a new GraalEngine.
     *
     * @param vertx         - Vertx instance
     * @param contextLogger - Logger to use for the engine itself
     * @param allowAccess   - List of annotation classes to mark methods as allowed access to JavaScript
     * @param debugOptions  - Debug options
     */
    public GraalEngine(Vertx vertx,
                       ContextLogger contextLogger,
                       List<Class<? extends Annotation>> allowAccess,
                       Map<String, String> debugOptions) {
        this.vertx = new GraalVertx(vertx);
        this.loggerJs = new ContextLoggerJs(contextLogger);

        // cache common source lookups
        final Source error = Source.create("js", "Error");
        final Source arrayBuffer = Source.create("js", "ArrayBuffer");

        var hostAccessBuilder = HostAccess.newBuilder(HostAccess.EXPLICIT)
                // map native JSON Object to Vert.x JSONObject
                .targetTypeMapping(
                        Map.class,
                        io.vertx.core.json.JsonObject.class, v -> {
                            final Value it = Value.asValue(v);
                            return it.hasMembers() && !it.hasArrayElements();
                        }, v -> new io.vertx.core.json.JsonObject(Json.encode(v)))

                // map native JSON Array to Vert.x JSONArray
                .targetTypeMapping(
                        List.class,
                        io.vertx.core.json.JsonArray.class, v -> {
                            final Value it = Value.asValue(v);
                            return it.hasArrayElements();
                        }, v -> new io.vertx.core.json.JsonArray(Json.encode(v)))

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
                            return it.hasArrayElements();
                        }, ArrayList::new)

                // map native JS List to ArrayList if Java is expecting an Iterable
                .targetTypeMapping(
                        List.class,
                        Iterable.class, v -> {
                            final Value it = Value.asValue(v);
                            return it.hasArrayElements();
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

                // map native JS String to S3TypeEnum enum
                .targetTypeMapping(
                        Value.class,
                        S3TypeEnum.class,
                        Value::isString,
                        v -> convertEnum(v.asString(), S3TypeEnum.class))

                // map native JS String to TimeUnit enum
                .targetTypeMapping(
                        Value.class,
                        TimeUnit.class,
                        Value::isString,
                        v -> convertEnum(v.asString(), TimeUnit.class))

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
                        });

        ListUtils.emptyIfNull(allowAccess).forEach(clazz ->
                hostAccessBuilder.allowAccessAnnotatedBy(clazz).allowImplementationsAnnotatedBy(clazz));

        hostAccess = hostAccessBuilder.build();

        final var logHandler = new TlLogHandler(contextLogger);
        Engine.Builder builder = Engine.newBuilder().logHandler(logHandler);
        if (MapUtils.isNotEmpty(debugOptions)) {
            builder.options(debugOptions);
            contextLogger.info("Creating Graal Engine with following debugging options : " + debugOptions);
        }
        engine = builder.build();
    }

    /**
     * Register codec.
     *
     * @param codecClass - Codec class to register
     */
    @HostAccess.Export
    public void registerCodec(Class<?> codecClass) {
        INSTALLED_CODECS.computeIfAbsent(codecClass.getName(),
                name -> vertx.getDelegate().eventBus()
                        .unregisterCodec(name)
                        .registerCodec(new JSObjectMessageCodec(name)));
    }

    /**
     * Create a new Context.
     *
     * @param buildOptions - Additional options for the context builder
     * @param deployedAt   - Location where the module is deployed, to determine the root folder directory
     * @return New Graal Context
     */
    public GraalContext newContext(Map<String, String> buildOptions, String deployedAt) {
        loggerJs.trace("Creating new GraalContext...");
        final List<Pattern> allowedClasses = createHostClassAllowedFilters(Lists.newArrayList(
                "java.lang.System",
                "java.net.URI",
                "java.time.Instant",
                "com.tracelink.dnp.sdk.graal.ESModuleIO",
                "io.vertx.core.json.Json",
                "com.tracelink.dnp.api.**",
                "io.vertx.core.json.JsonArray",
                "io.vertx.core.json.JsonObject"));

        final Context.Builder builder = Context.newBuilder(JsUtils.LANG)
                .allowCreateProcess(false)
                .allowCreateThread(false)
                .allowIO(true)
                .allowNativeAccess(false)
                .allowEnvironmentAccess(EnvironmentAccess.NONE)
                .allowHostAccess(hostAccess)
                .allowPolyglotAccess(PolyglotAccess.ALL)
                .allowHostClassLoading(false)
                .allowHostClassLookup(test -> allowedFilter(allowedClasses, test))
                .option("js.intl-402", "true");

        // Set the engine
        builder.engine(engine);

        // Allow specifying the custom ecma version
        builder.option("js.ecmascript-version", System.getProperty("js.ecmascript-version", "2020"));

        // Set any custom options
        Optional.ofNullable(buildOptions)
                .ifPresent(bo -> bo.forEach(builder::option));

        Context context = builder.build();

        // install the codec if needed
        if (codecInstalled.compareAndSet(false, true)) {
            // register a default codec to allow JSON messages directly from GraalJS to the JVM world
            final GraalConsumer<?> callback = value -> registerCodec(value.getClass());

            context.eval(
                    Source.newBuilder("js", "(function (fn) { fn({}); })", "<class-lookup>")
                            .cached(false).internal(true).buildLiteral()
            ).execute(callback);

            context.eval(
                    Source.newBuilder("js", "(function (fn) { fn([]); })", "<class-lookup>")
                            .cached(false).internal(true).buildLiteral()
            ).execute(callback);
        }

        var bindings = context.getBindings(JsUtils.LANG);

        // Remove specific features that we don't want to expose
        for (String identifier : Arrays.asList("exit", "quit", "Packages", "java", "javafx", "javax", "org", "edu")) {
            bindings.removeMember(identifier);
        }

        // The resulting folder is rooted at the path you specified, and JavaScript code won't be able to "escape"
        // that root by using ../../...
        // In other words, it behaves as is the root folder was the root of the filesystem.
        Path rootDirectory = Path.of(deployedAt).toAbsolutePath().normalize();
        loggerJs.trace("Setting root directory to {}", rootDirectory);
        var io = new ESModuleIO(vertx, rootDirectory.toString());

        // Override the default load function to allow proper mapping of file for debugging
        bindings.putMember("load", new GraalFunction<Object, Value>() {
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
                        final String script = (String) ((Map) value).get("script");
                        // might be optional
                        final String name = (String) ((Map) value).get("name");

                        if (name != null && name.length() > 0) {
                            final URI uri;
                            if (name.charAt(0) != '/') {
                                // relative uri
                                uri = new File(io.getCwd(), name).toURI();
                            } else {
                                // absolute uri
                                uri = new File(name).toURI();
                            }
                            source = Source.newBuilder("js", script, uri.getPath()).uri(uri).build();
                        } else {
                            source = Source.newBuilder("js", script, "<module-wrapper>").cached(false).build();
                        }
                    } else {
                        throw new RuntimeException("TypeError: cannot load [" + value.getClass() + "]");
                    }

                    return context.eval(source);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }
        });

        // Load default scripts into the context
        bindings.putMember("vertx", vertx);
        bindings.putMember("log", loggerJs);
        bindings.putMember("io", io);
        polyfillScripts.forEach(context::eval);

        context.enter();
        var jvmNPM = context.eval(Source.create(JsUtils.LANG, loadResource("/js/jvm-npm.js")));
        context.leave();

        jvmNPM.getMember("createRoot").execute(io);
        bindings.putMember("runtime", jvmNPM);

        bindings.removeMember("vertx");
        bindings.removeMember("io");
        return new GraalContext(context, io);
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

    private boolean allowedFilter(List<Pattern> allowed, String test) {
        return allowed.stream()
                .anyMatch(pattern -> pattern.matcher(test).matches());
    }

    static List<Pattern> createHostClassAllowedFilters(List<String> globs) {
        return globs.stream()
                .map(GraalEngine::createPattern)
                .collect(Collectors.toList());
    }

    private static Pattern createPattern(String glob) {
        boolean negate = false;
        String regex = glob;

        if (glob.charAt(0) == '!') {
            negate = true;
            regex = glob.substring(1);
        }

        return Pattern.compile(
                (negate ? "^(?!" : "")
                        + regex
                        // replace dots
                        .replace(".", "(\\.|/)")
                        // replace stars
                        .replace("*", "[^\\.]+")
                        // replace double stars
                        .replace("[^\\.]+[^\\.]+", ".*")
                        // replace ?
                        .replace("?", "\\w")
                        + (negate ? "$).*$" : "")
        );
    }

    private static <T extends Enum<T>> T convertEnum(String name, Class<T> enumClass) {
        return Try.ofNullable(name)
                .filter(StringUtils::isNotEmpty)
                .map(String::toUpperCase)
                .mapTry(val -> Enum.valueOf(enumClass, val))
                .orElseThrow(ex -> new IllegalArgumentException(
                        String.format("Invalid value '%s' for type '%s'", name, enumClass.getSimpleName())));
    }
}
