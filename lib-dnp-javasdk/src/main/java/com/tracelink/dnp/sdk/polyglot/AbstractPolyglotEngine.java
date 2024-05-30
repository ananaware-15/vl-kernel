package com.tracelink.dnp.sdk.polyglot;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.TlLogHandler;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Engine;
import org.graalvm.polyglot.EnvironmentAccess;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.PolyglotAccess;
import org.graalvm.polyglot.Value;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public abstract class AbstractPolyglotEngine implements PolyglotEngine {

    protected static final String METRIC_PREFIX = "polyglot.executor.";

    private final List<Pattern> allowedClasses = createHostClassAllowedFilters(Lists.newArrayList(
            "java.lang.System",
            "java.net.URI",
            "java.time.Instant",
            "java.nio.ByteBuffer",
            "io.vertx.core.json.Json",
            "io.vertx.core.json.JsonArray",
            "io.vertx.core.json.JsonObject",
            "com.tracelink.dnp.sdk.featureflags.FeatureFlagClientImpl"));

    protected final Vertx vertx;
    protected final CachedFileSystem fileSystem;
    protected final ContextLogger logger;
    protected final MetricRegistry metricRegistry;
    protected final StructuredClone structuredClone;

    private final Language language;
    private final Engine engine;
    private HostAccess hostAccess;

    /**
     * Construct the engine.
     *
     * @param builder         - Engine builder
     * @param language        - Supported language
     * @param structuredClone - Guest object cloner
     */
    public AbstractPolyglotEngine(PolyglotEngineBuilder builder, Language language, StructuredClone structuredClone) {
        this.language = language;
        this.vertx = builder.getVertx();
        this.logger = builder.getLogger();
        this.fileSystem = builder.getFileSystem();
        this.metricRegistry = builder.getMetricRegistry();
        this.structuredClone = structuredClone;

        // Build Graal Engine
        final var logHandler = new TlLogHandler(logger);
        Engine.Builder engineBuilder = Engine.newBuilder(language.id())
                .logHandler(logHandler)
                .option("engine.WarnInterpreterOnly", "false");

        Map<String, String> debugOptions = Optional.ofNullable(builder.getDebugOptions())
                .map(EngineDebugOptions::toMap)
                .orElse(Collections.emptyMap());
        if (MapUtils.isNotEmpty(debugOptions)) {
            engineBuilder.options(debugOptions);
            logger.info("Creating {} Graal Engine with following debugging options : {}", language, debugOptions);
        }
        this.engine = engineBuilder.build();
    }

    /**
     * Initialize the engine.
     *
     * @param builder - Engine builder
     */
    @Override
    public PolyglotEngine initialize(PolyglotEngineBuilder builder) {
        HostAccess.Builder hostAccessBuilder = createHostAccessBuilder();

        ListUtils.emptyIfNull(builder.getAllowAccess()).forEach(clazz ->
                hostAccessBuilder.allowAccessAnnotatedBy(clazz).allowImplementationsAnnotatedBy(clazz));

        this.hostAccess = hostAccessBuilder.build();
        return this;
    }

    /**
     * Close the engine.
     */
    @Override
    public void close() {
        engine.close(true);
    }

    /**
     * Create a new PolyglotContext.
     *
     * @return New PolyglotContext
     */
    @Override
    public PolyglotContext newContext() {
        return newContext(logger);
    }

    /**
     * Create a new PolyglotContext.
     *
     * @param logger - Context logger
     * @return New PolyglotContext
     */
    @Override
    public PolyglotContext newContext(ContextLogger logger) {
        throwIfUninitialized();

        Timer.Sample newContextSample = Timer.start();
        try {
            Context context = createContextBuilder().build();
            Timer.Sample initializeContextSample = Timer.start();
            initializeContext(context);

            Timer timer = metricRegistry.timer(METRIC_PREFIX + "initializeContext");
            initializeContextSample.stop(timer);

            return new PolyglotContextImpl(context, language, metricRegistry, logger);
        } catch (Exception ex) {
            logger.error("Failed to create new context", ex);
            throw new RuntimeException(ex);
        } finally {
            Timer timer = metricRegistry.timer(METRIC_PREFIX + "newContext");
            newContextSample.stop(timer);
        }
    }

    /**
     * Throw an IllegalStateException if the engine is not initialized.
     */
    void throwIfUninitialized() {
        if (hostAccess == null) {
            throw new IllegalStateException("Engine is not initialized");
        }
    }

    /**
     * Create generic HostAccess builder, suitable for any target language.
     *
     * @return HostAccess builder
     */
    protected HostAccess.Builder createHostAccessBuilder() {
        //noinspection unchecked
        return HostAccess.newBuilder(HostAccess.EXPLICIT)
                .allowArrayAccess(true)
                .allowBufferAccess(true)
                .allowListAccess(true)
                .allowMapAccess(true)
                .allowAccessInheritance(true)

                // map native Object to Vert.x TLJsonObject
                .targetTypeMapping(
                        Map.class,
                        TLJsonObject.class, v -> {
                            final Value it = Value.asValue(v);
                            return it.hasMembers() && !it.hasArrayElements();
                        }, TLJsonObject::of)

                // map native Object to Vert.x JSONObject
                .targetTypeMapping(
                        Map.class,
                        io.vertx.core.json.JsonObject.class, v -> {
                            final Value it = Value.asValue(v);
                            return it.hasMembers() && !it.hasArrayElements();
                        }, v -> new io.vertx.core.json.JsonObject(TLJsonObject.of(v).toString()))

                // map native Array to Vert.x JSONArray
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

                // Create new ArrayList for polyglot lists, in case Java wishes to iterate over the list
                // using multiple threads (i.e. Observable.fromIterable)
                .targetTypeMapping(
                        List.class,
                        List.class, v -> {
                            final Value it = Value.asValue(v);
                            return it.hasArrayElements();
                        }, ArrayList::new)

                // map native polyglot List to ArrayList if Java is expecting an Iterable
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
                            final Value it = Value.asValue(v);
                            return it.hasArrayElements() && (
                                    (it.getArraySize() == 0)
                                            || (it.getArraySize() > 0 && it.getArrayElement(0).isString()));
                        }, x -> (String[]) x.toArray(String[]::new))

                // Ensure Arrays are exposed as List when the Java API is accepting Object
                .targetTypeMapping(
                        List.class,
                        Object.class, v -> {
                            final Value it = Value.asValue(v);
                            return it.hasMembers() && it.hasArrayElements();
                        }, v -> v,
                        HostAccess.TargetMappingPrecedence.LOW)

                // map guest typed array buffer to byte array
                .targetTypeMapping(
                        Value.class,
                        byte[].class,
                        // ensure that the type really matches
                        v -> isScriptObject(v) && v.hasArrayElements(),
                        v -> {
                            byte[] bytes = new byte[(int) v.getArraySize()];
                            for (int i = 0; i < v.getArraySize(); ++i) {
                                Value element = v.getArrayElement(i);
                                bytes[i] = element.asByte();
                            }
                            return bytes;
                        })

                // map guest typed array buffer to ByteBuffer
                .targetTypeMapping(
                        Value.class,
                        ByteBuffer.class,
                        // ensure that the type really matches
                        v -> isScriptObject(v) && v.hasArrayElements(),
                        v -> ((ByteBuffer) structuredClone.cloneObject(v)))

                // map native polyglot String to S3TypeEnum enum
                .targetTypeMapping(
                        Value.class,
                        S3TypeEnum.class,
                        Value::isString,
                        v -> convertEnum(v.asString(), S3TypeEnum.class))

                // map native polyglot String to TimeUnit enum
                .targetTypeMapping(
                        Value.class,
                        TimeUnit.class,
                        Value::isString,
                        v -> convertEnum(v.asString(), TimeUnit.class));
    }

    /**
     * Create generic Context builder, suitable for any target language.
     *
     * @return Context builder
     */
    protected Context.Builder createContextBuilder() {
        return Context.newBuilder(language.id())
                .allowCreateProcess(false)
                .allowCreateThread(false)
                .allowIO(true)
                .allowNativeAccess(false)
                .allowEnvironmentAccess(EnvironmentAccess.NONE)
                .allowHostAccess(hostAccess)
                .allowPolyglotAccess(PolyglotAccess.ALL)
                .allowHostClassLoading(false)
                .allowHostClassLookup(this::allowedFilter)
                .fileSystem(fileSystem)
                .engine(engine);
    }

    /**
     * Initialize the Graal context.
     *
     * @param context - Graal context
     */
    protected void initializeContext(Context context) {
        // Nothing to do
    }

    private boolean allowedFilter(String test) {
        return allowedClasses.stream()
                .anyMatch(pattern -> pattern.matcher(test).matches());
    }

    private static List<Pattern> createHostClassAllowedFilters(List<String> globs) {
        return globs.stream()
                .map(AbstractPolyglotEngine::createPattern)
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

    /**
     * Is script like object.
     *
     * @param value the value to consider
     * @return true for non null, unknown shape and not Proxy
     */
    protected static boolean isScriptObject(Value value) {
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

    private static <T extends Enum<T>> T convertEnum(String name, Class<T> enumClass) {
        return Try.ofNullable(name)
                .filter(StringUtils::isNotEmpty)
                .map(String::toUpperCase)
                .mapTry(val -> Enum.valueOf(enumClass, val))
                .orElseThrow(ex -> new IllegalArgumentException(
                        String.format("Invalid value '%s' for type '%s'", name, enumClass.getSimpleName())));
    }
}
