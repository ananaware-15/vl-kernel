package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.oracle.truffle.js.runtime.JSContextOptions;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJs;
import com.tracelink.dnp.sdk.polyglot.PolyglotEngine;
import com.tracelink.dnp.sdk.polyglot.PolyglotEngineBuilder;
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

import java.lang.annotation.Annotation;
import java.math.BigDecimal;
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
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class GraalEngine implements PolyglotEngine {

    private static final ConcurrentMap<String, EventBus> INSTALLED_CODECS = Maps.newConcurrentMap();

    private final GraalVertx vertx;
    private final ContextLoggerJs loggerJs;
    private final HostAccess hostAccess;
    private final Engine engine;
    private final Source jvmNpmSource;
    // lazy install the codec
    private final AtomicBoolean codecInstalled = new AtomicBoolean(false);
    private final Map<String, Object> writeFileLock = Maps.newConcurrentMap();
    private final Map<String, Source> builtSources = Maps.newConcurrentMap();
    private final List<Source> polyfillScripts = Arrays.asList(
            //Setting all the polyfillScripts to internal so that they are not visible to external users when debugging
            GraalSource.builder()
                    .withResource("/js/polyfill/json.js")
                    .build()
                    .getSource(),
            GraalSource.builder()
                    .withResource("/js/polyfill/global.js")
                    .build()
                    .getSource(),
            GraalSource.builder()
                    .withResource("/js/polyfill/date.js")
                    .build()
                    .getSource(),
            GraalSource.builder()
                    .withResource("/js/polyfill/console.js")
                    .build()
                    .getSource(),
            GraalSource.builder()
                    .withResource("/js/polyfill/arraybuffer.js")
                    .build()
                    .getSource(),
            GraalSource.builder()
                    .withResource("/js/polyfill/createPromise.js")
                    .build()
                    .getSource(),
            GraalSource.builder()
                    .withResource("/js/polyfill/javaToJsConversionUtil.js")
                    .build()
                    .getSource(),
            GraalSource.builder()
                    .withResource("/js/polyfill/uuid.js")
                    .build()
                    .getSource(),
            GraalSource.builder()
                    .withResource("/js/polyfill/error/BadRequestError.js")
                    .build()
                    .getSource(),
            GraalSource.builder()
                    .withResource("/js/polyfill/error/NotFoundError.js")
                    .build()
                    .getSource()
    );
    private final List<Pattern> allowedClasses = createHostClassAllowedFilters(Lists.newArrayList(
            "java.lang.System",
            "java.net.URI",
            "java.time.Instant",
            "java.nio.ByteBuffer",
            "com.tracelink.dnp.sdk.graal.ESModuleIO",
            "io.vertx.core.json.Json",
            "io.vertx.core.json.JsonArray",
            "io.vertx.core.json.JsonObject",
            "com.tracelink.dnp.sdk.featureflags.FeatureFlagClientImpl"));

    private ContextBuildOptions buildOptions = new ContextBuildOptions();
    private String deployedAt = ".";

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

    /**
     * Construct GraalEngine.
     *
     * @param builder - Engine builder
     */
    public GraalEngine(PolyglotEngineBuilder builder) {
        this(builder.getVertx(), builder.getLogger(), builder.getAllowAccess(), builder.getDebugOptions().toMap());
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
        final Source arrayBuffer = Source.create("js", "ArrayBuffer");

        @SuppressWarnings("unchecked")
        var hostAccessBuilder = HostAccess.newBuilder(HostAccess.EXPLICIT)
                .allowArrayAccess(true)
                .allowBufferAccess(true)
                .allowListAccess(true)
                .allowMapAccess(true)
                .allowAccessInheritance(true)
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

                // Map List<String> to String[]
                .targetTypeMapping(
                        List.class,
                        String[].class, v -> {
                            boolean result = false;
                            final Value it = Value.asValue(v);
                            if (it.hasArrayElements()) {
                                if (it.getArraySize() > 0 && it.getArrayElement(0).isString()) {
                                    result = true;
                                } else if (it.getArraySize() == 0) {
                                    result = true;
                                }
                            }
                            return result;
                        }, x -> (String[]) x.toArray(String[]::new))

                // Ensure Arrays are exposed as List when the Java API is accepting Object
                .targetTypeMapping(
                        List.class,
                        Object.class, v -> {
                            final Value it = Value.asValue(v);
                            return it.hasMembers() && it.hasArrayElements();
                        }, v -> v,
                        HostAccess.TargetMappingPrecedence.LOW)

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
                        Value::isException,
                        JsUtils::jsErrorToException,
                        HostAccess.TargetMappingPrecedence.HIGHEST);

        ListUtils.emptyIfNull(allowAccess).forEach(clazz ->
                hostAccessBuilder.allowAccessAnnotatedBy(clazz).allowImplementationsAnnotatedBy(clazz));

        hostAccess = hostAccessBuilder.build();

        final var logHandler = new TlLogHandler(contextLogger);
        Engine.Builder builder = Engine.newBuilder()
                .logHandler(logHandler)
                .option("engine.WarnInterpreterOnly", "false");
        if (MapUtils.isNotEmpty(debugOptions)) {
            builder.options(debugOptions);
            contextLogger.info("Creating Graal Engine with following debugging options : " + debugOptions);
        }
        engine = builder.build();

        jvmNpmSource = GraalSource.builder()
                .withResource("/js/jvm-npm.js")
                .withName("jvm-npm")
                .build()
                .getSource();
    }

    /**
     * Set the build options for new contexts.
     *
     * @param buildOptions - Build options
     * @return This engine, for chaining
     */
    public GraalEngine withBuildOptions(ContextBuildOptions buildOptions) {
        this.buildOptions = buildOptions;
        return this;
    }

    /**
     * Set the deployedAt location for new contexts.
     *
     * @param deployedAt - Location where the module is deployed, to determine the root folder directory
     * @return This engine, for chaining
     */
    public GraalEngine withDeployedAt(String deployedAt) {
        this.deployedAt = deployedAt;
        return this;
    }

    @Override
    public GraalEngine initialize(PolyglotEngineBuilder builder) {
        ModuleContext moduleContext = builder.getModuleContext();
        JsConfigOptions configOptions = new JsConfigOptions(moduleContext.getConfigMap());
        ContextBuildOptions buildOptions = new ContextBuildOptions()
                .withEnableHotReload(configOptions.isEnableHotReload());

        return withBuildOptions(buildOptions).withDeployedAt(moduleContext.getDeployedAt());
    }

    /**
     * Close the engine.
     */
    @Override
    public void close() {
        this.engine.close(true);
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
     * @return New Graal Context
     */
    @Override
    public GraalContext newContext() {
        return newContext(loggerJs);
    }

    /**
     * Create a new PolyglotContext.
     *
     * @param logger - Context logger
     * @return New PolyglotContext
     */
    @Override
    public GraalContext newContext(ContextLogger logger) {
        logger.trace("Creating new GraalContext...");

        final Context.Builder builder = Context.newBuilder(JsUtils.LANG)
                .allowCreateProcess(false)
                .allowCreateThread(false)
                .allowIO(true)
                .allowNativeAccess(false)
                .allowEnvironmentAccess(EnvironmentAccess.NONE)
                .allowHostAccess(hostAccess)
                .allowPolyglotAccess(PolyglotAccess.ALL)
                .allowHostClassLoading(false)
                .allowHostClassLookup(this::allowedFilter)
                .option(JSContextOptions.INTL_402_NAME, Boolean.TRUE.toString())
                .option(JSContextOptions.FOREIGN_OBJECT_PROTOTYPE_NAME, Boolean.TRUE.toString())
                .engine(engine);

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
        logger.trace("Setting root directory to {}", rootDirectory);
        var io = new ESModuleIO(rootDirectory.toString());

        Optional.ofNullable(buildOptions)
                .map(ContextBuildOptions::getAdditionalModuleLoadDirectory)
                .ifPresent(io::setAdditionalModuleLoadDirectory);

        // Override the default load function to allow proper mapping of file for debugging
        var loadFunction = new GraalSourceLoadFunction(
                context,
                io,
                writeFileLock,
                builtSources,
                buildOptions,
                deployedAt,
                logger);

        bindings.putMember("load", loadFunction);

        // Load default scripts into the context
        bindings.putMember("vertx", vertx);
        bindings.putMember("log", logger);
        bindings.putMember("io", io);
        polyfillScripts.forEach(context::eval);

        context.enter();
        var jvmNPM = context.eval(jvmNpmSource);
        context.leave();

        jvmNPM.getMember("createRoot").execute(io);
        bindings.putMember("runtime", jvmNPM);

        bindings.removeMember("vertx");
        bindings.removeMember("io");
        return new GraalContext(context, io, logger, loadFunction);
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

    private boolean allowedFilter(String test) {
        return allowedClasses.stream()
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
