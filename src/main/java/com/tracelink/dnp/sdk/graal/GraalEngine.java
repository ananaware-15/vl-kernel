package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJs;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.TlLogHandler;
import com.tracelink.dnp.utils.functional.Try;
import io.netty.buffer.Unpooled;
import io.vertx.core.buffer.Buffer;
import io.vertx.reactivex.core.Vertx;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Engine;
import org.graalvm.polyglot.EnvironmentAccess;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.PolyglotAccess;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.tracelink.dnp.utils.ResourceUtils.loadResource;

public class GraalEngine {

    private final GraalVertx vertx;
    private final ContextLoggerJs loggerJs;
    private final HostAccess hostAccess;
    private final Engine engine;
    private final List<Source> polyfillScripts = Arrays.asList(
            Source.create(JsUtils.LANG, loadResource("/js/polyfill/json.js")),
            Source.create(JsUtils.LANG, loadResource("/js/polyfill/global.js")),
            Source.create(JsUtils.LANG, loadResource("/js/polyfill/date.js")),
            Source.create(JsUtils.LANG, loadResource("/js/polyfill/console.js")),
            Source.create(JsUtils.LANG, loadResource("/js/polyfill/createPromise.js"))
    );

    /**
     * Construct a new GraalEngine.
     *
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
     * @return New Graal Context
     */
    public Context newContext() {
        final List<String> allowedClasses = Arrays.asList(
                "java.lang.System",
                "java.time.Instant",
                "io.vertx.core.json.Json",
                "io.vertx.core.json.JsonArray",
                "io.vertx.core.json.JsonObject",
                "io.vertx.reactivex.core.Vertx");

        final Context.Builder builder = Context.newBuilder("js")
                .engine(engine)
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

        // allow specifying the custom ecma version
        builder.option("js.ecmascript-version", System.getProperty("js.ecmascript-version", "2019"));

        Context context = builder.build();

        // Load default scripts into the context
        context.getBindings(JsUtils.LANG).putMember("vertx", vertx);
        context.getBindings(JsUtils.LANG).putMember("log", loggerJs);
        polyfillScripts.forEach(context::eval);
        context.getBindings(JsUtils.LANG).removeMember("vertx");

        return context;
    }

    /**
     * Construct a new Graal Context that wraps a JavaScript event handler.
     *
     * @param dnpContextJs   - DNP Context JS
     * @param scriptLocation - Script location
     * @return GraalEventContext
     */
    public Try<GraalEventContext> newEventContext(DnpContextJs dnpContextJs, String scriptLocation) {
        return newEventContext(dnpContextJs, scriptLocation, GraalEventContext.EVENT_HANDLER_NAME);
    }

    /**
     * Construct a new Graal Context that wraps a JavaScript event handler.
     *
     * @param dnpContextJs      - DNP Context JS
     * @param scriptLocation    - Script location
     * @param handlerEntryPoint - Name of the function that is the handler's entry point
     * @return GraalEventContext
     */
    public Try<GraalEventContext> newEventContext(DnpContextJs dnpContextJs,
                                                  String scriptLocation,
                                                  String handlerEntryPoint) {
        Context context = newContext();

        // Load event script into the context and return
        return Try.of(() -> Files.readString(Paths.get(scriptLocation)))
                .map(source -> context.eval(Source.create(JsUtils.LANG, source)))
                .filter(x -> context.getBindings(JsUtils.LANG).hasMember(handlerEntryPoint))
                .map(x -> new GraalEventContext(dnpContextJs, context, handlerEntryPoint))
                .recoverWith(ex -> ex instanceof NoSuchElementException
                        ? Try.failure(new IllegalArgumentException(
                        String.format("JS file '%s' missing event handler function '%s'",
                                scriptLocation, GraalEventContext.EVENT_HANDLER_NAME)))
                        : Try.failure(ex));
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
