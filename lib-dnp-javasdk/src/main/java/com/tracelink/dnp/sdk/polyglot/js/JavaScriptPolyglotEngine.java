package com.tracelink.dnp.sdk.polyglot.js;

import com.google.common.collect.Maps;
import com.oracle.truffle.js.runtime.JSContextOptions;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJs;
import com.tracelink.dnp.sdk.polyglot.AbstractPolyglotEngine;
import com.tracelink.dnp.sdk.polyglot.HostExportConsumer;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotEngine;
import com.tracelink.dnp.sdk.polyglot.PolyglotEngineBuilder;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.utils.JsUtils;
import io.netty.buffer.Unpooled;
import io.vertx.core.buffer.Buffer;
import io.vertx.reactivex.core.eventbus.EventBus;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import java.io.InputStream;
import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class JavaScriptPolyglotEngine extends AbstractPolyglotEngine implements PolyglotEngine {

    private static final ConcurrentMap<String, EventBus> INSTALLED_CODECS = Maps.newConcurrentMap();
    private static final Language LANG = Language.JavaScript;
    private static final IO IO_INSTANCE = new IO();

    private final AtomicBoolean codecInstalled = new AtomicBoolean(false);
    private final List<Source> polyfillScripts = Arrays.asList(
            //Setting all the polyfillScripts to internal so that they are not visible to external users when debugging
            PolyglotSource.builder()
                    .withLanguage(Language.JavaScript)
                    .withResource("/js/polyfill/json.js")
                    .build()
                    .getSource(),
            PolyglotSource.builder()
                    .withLanguage(Language.JavaScript)
                    .withResource("/js/polyfill/global.js")
                    .build()
                    .getSource(),
            PolyglotSource.builder()
                    .withLanguage(Language.JavaScript)
                    .withResource("/js/polyfill/date.js")
                    .build()
                    .getSource(),
            PolyglotSource.builder()
                    .withLanguage(Language.JavaScript)
                    .withResource("/js/polyfill/console.js")
                    .build()
                    .getSource(),
            PolyglotSource.builder()
                    .withLanguage(Language.JavaScript)
                    .withResource("/js/polyfill/arraybuffer.js")
                    .build()
                    .getSource(),
            PolyglotSource.builder()
                    .withLanguage(Language.JavaScript)
                    .withResource("/js/polyfill/uuid.js")
                    .build()
                    .getSource()
    );

    /**
     * Construct a JavaScript engine.
     *
     * @param builder - Engine builder
     */
    public JavaScriptPolyglotEngine(PolyglotEngineBuilder builder) {
        // Convert logger to JS logger
        super(builder.withLogger(new ContextLoggerJs(builder.getLogger())), LANG);
    }

    /**
     * Register codec.
     *
     * @param codecClass - Codec class to register
     */
    @HostAccess.Export
    public void registerCodec(Class<?> codecClass) {
        logger.info("SJK registerCodec {} : {}",
                codecClass.getName(), INSTALLED_CODECS.containsKey(codecClass.getName()));

        INSTALLED_CODECS.computeIfAbsent(codecClass.getName(), name -> {
            logger.info("SJK unregisterCodec " + name);
            vertx.eventBus().unregisterCodec(name);
            logger.info("SJK registerCodec " + name);
            vertx.eventBus().registerCodec(new JavaScriptObjectMessageCodec(name));
            logger.info("SJK registerCodec DONE " + name);
            return vertx.eventBus();
        });
    }

    /**
     * Create a HostAccess builder for use with JavaScript.
     *
     * @return HostAccess builder
     */
    @Override
    protected HostAccess.Builder createHostAccessBuilder() {
        final Source arrayBuffer = Source.create(LANG.id(), "ArrayBuffer");

        return super.createHostAccessBuilder()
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
                        Value::isException,
                        JsUtils::jsErrorToException,
                        HostAccess.TargetMappingPrecedence.HIGHEST);
    }

    @Override
    protected Context.Builder createContextBuilder() {
        Map<String, String> options = Map.of(
                JSContextOptions.INTL_402_NAME, Boolean.TRUE.toString(),
                JSContextOptions.ESM_EVAL_RETURNS_EXPORTS_NAME, Boolean.TRUE.toString(),
                JSContextOptions.COMMONJS_REQUIRE_NAME, Boolean.TRUE.toString(),
                JSContextOptions.COMMONJS_REQUIRE_CWD_NAME, fileSystem.getImportDirectory().toString()
        );

        return super.createContextBuilder()
                .allowExperimentalOptions(true)
                .options(options);
    }

    /**
     * Initialize the Graal context.
     *
     * @param context - Graal context
     */
    @Override
    protected void initializeContext(Context context) {
        super.initializeContext(context);

        logger.info("SJK Initializing new context A : " + codecInstalled.get());
        // install the codec if needed
        if (codecInstalled.compareAndSet(false, true)) {
            // register a default codec to allow JSON messages directly from GraalJS to the JVM world
            final HostExportConsumer<?> callback = value -> registerCodec(value.getClass());
            logger.info("SJK Initializing new context B");

            Source objLookup = Source.newBuilder(LANG.id(), "(function (fn) { fn({}); })", "<class-lookup>")
                    .cached(false).internal(true).buildLiteral();
            logger.info("SJK Initializing new context B.1");

            Value eval = context.eval(objLookup);
            logger.info("SJK Initializing new context B.2 {}", eval.isNull());

            eval.execute(callback);
            logger.info("SJK Initializing new context C");

            context.eval(
                    Source.newBuilder(LANG.id(), "(function (fn) { fn([]); })", "<class-lookup>")
                            .cached(false).internal(true).buildLiteral())
                    .execute(callback);
            logger.info("SJK Initializing new context D");
        }

        logger.info("SJK Initializing new context 0");

        Value bindings = context.getBindings(JsUtils.LANG);
        logger.info("SJK Initializing new context 1");

        // Remove specific features that we don't want to expose
        for (String identifier : Arrays.asList("exit", "quit", "Packages", "java", "javafx", "javax", "org", "edu")) {
            bindings.removeMember(identifier);
        }

        logger.info("SJK Initializing new context 2");
        // Load default scripts into the context
        bindings.putMember("vertx", vertx);
        bindings.putMember("log", logger);
        bindings.putMember("io", IO_INSTANCE);
        logger.info("SJK Initializing new context 3");

        context.enter();
        polyfillScripts.forEach(context::eval);
        context.leave();
        logger.info("SJK Initializing new context 4");

        bindings.removeMember("vertx");
        bindings.removeMember("io");
        logger.info("SJK Initializing new context 5");
    }

    @SuppressWarnings("unused")
    public static class IO {
        @HostAccess.Export
        public String uuidv4() {
            return uuid();
        }

        @HostAccess.Export
        public InputStream in() {
            return System.in;
        }

        @HostAccess.Export
        public PrintStream out() {
            return System.out;
        }

        @HostAccess.Export
        public PrintStream err() {
            return System.err;
        }
    }
}
