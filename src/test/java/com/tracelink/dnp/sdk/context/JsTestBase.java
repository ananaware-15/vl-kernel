package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.oracle.truffle.js.runtime.JSErrorType;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsError;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientsCache;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientsRxCache;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.TlLogHandler;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.netty.buffer.Unpooled;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Handler;
import io.vertx.core.buffer.Buffer;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Engine;
import org.graalvm.polyglot.EnvironmentAccess;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.PolyglotAccess;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.junit.Before;
import org.junit.BeforeClass;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static com.tracelink.dnp.utils.ResourceUtils.loadResource;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

public class JsTestBase extends ContextTestHelper {
    protected static final String LANG = "js";
    protected static GraalEngine graalEngine;
    private static Vertx vertx;

    @Mock
    protected ContextLogger contextLogger;

    @Mock
    protected static EventBus eventBus;

    protected DnpContextJs dnpContextJs;
    protected DnpContextRx dnpContext;

    @BeforeClass
    public static void beforeAll() {
        eventBus = PowerMockito.mock(EventBus.class);

        vertx = PowerMockito.mock(Vertx.class);
        PowerMockito.when(vertx.eventBus()).thenReturn(eventBus);
        PowerMockito.doAnswer(inv -> {
            Handler<Void> handler = inv.getArgument(0);
            handler.handle(null);
            return null;
        }).when(vertx).runOnContext(any());

        ContextLogger logger = PowerMockito.mock(ContextLogger.class);
        graalEngine = new GraalEngine(vertx, logger);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        RxJavaPlugins.setIoSchedulerHandler(scheduler -> Schedulers.trampoline());

        contextLogger = PowerMockito.mock(ContextLogger.class);

        PrefixLookupManager prefixLookupManager = PowerMockito.mock(PrefixLookupManager.class);
        PowerMockito.when(prefixLookupManager.getPrefix(anyString(), anyString(), anyString()))
                .thenAnswer(inv -> {
                    String appName = inv.getArgument(0);
                    return Single.just(appName + ":");
                });

        PrefixLookupRegistry.setPrefixLookupManager(prefixLookupManager);

        TLDBClientsCache.getInstance().init(vertx);
        TLDBClientsRxCache.getInstance().init(vertx);

        JsonObject defaultConfig = new JsonObject();
        defaultConfig.put("initialOwner", "test");
        defaultConfig.put("initialInternalDataSpace", "test");
        defaultConfig.put("initialOutboundDataSpace", "test");

        HeadersInternalRequestHeaderV2 header = createRequestHeader();
        ModuleContext moduleContext = buildModuleContext();

        dnpContext = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withConfig(defaultConfig)
                .withHeader(header)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .buildRx();
        dnpContextJs = new DnpContextJs(dnpContext);
    }

    protected Context createContext() {
        // cache common source lookups
        final Source error = Source.create("js", "Error");
        final Source arrayBuffer = Source.create("js", "ArrayBuffer");

        HostAccess hostAccess = HostAccess.newBuilder(HostAccess.EXPLICIT)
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
                                return Buffer.buffer(Unpooled.wrappedBuffer(v.getMember("nioByteBuffer").as(ByteBuffer.class)));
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
        final var engine = Engine.newBuilder()
                .logHandler(logHandler)
                .build();

        final List<String> allowedClasses = Arrays.asList(
                "java.lang.System",
                "java.time.Instant",
                "io.vertx.core.json.Json",
                "io.vertx.core.json.JsonArray",
                "io.vertx.core.json.JsonObject");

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
        context.getBindings(JsUtils.LANG).putMember("vertx", vertx);
        context.eval(Source.create(LANG, loadResource("/js/polyfill/json.js")));
        context.eval(Source.create(LANG, loadResource("/js/polyfill/global.js")));
        context.eval(Source.create(LANG, loadResource("/js/polyfill/date.js")));

        return context;
    }

    protected String getPromiseValue(Value arg) {
        String json;
        if (arg.isNull()) {
            json = getJsErrorJson("Invalid JavaScript handler, return missing");
        } else {
            json = Try.of(() -> arg.as(Map.class))
                    .filter(map -> !map.isEmpty())
                    .flatMap(Json::encode)
                    .getOrElseGet(ex -> {
                        String innerJson = "";
                        // Possibly a JavaScript error
                        if (arg.hasMember("name") && arg.hasMember("message")) {
                            String name = arg.getMember("name").asString();
                            String message = arg.getMember("message").asString();
                            String stack = Try.ofNullable(arg.getMember("stack"))
                                    .mapTry(Value::asString)
                                    .map(st -> st.split("\n"))
                                    .map((Function<String[], List<String>>) Lists::newArrayList)
                                    .map(list -> {
                                        list.remove(0);
                                        list = list.stream().map(String::trim).collect(Collectors.toList());
                                        return String.join("\t", list);
                                    })
                                    .getOrElseGet(th -> "");

                            // If "name" is a JSErrorType then this is a JavaScript error
                            innerJson = Try.of(() -> JSErrorType.valueOf(name))
                                    .map(err -> "JavaScript error '" + name + ": " + message + "' " + stack)
                                    .map(this::getJsErrorJson)
                                    .getOrElseGet(th -> "");
                        }

                        if (StringUtils.isEmpty(innerJson)) {
                            innerJson = Try.of(arg::asString)
                                    .getOrElseGet(th -> getJsErrorJson("JavaScript unknown error"));
                        }

                        return innerJson;
                    });
        }

        return json;
    }

    @SuppressWarnings("SameParameterValue")
    protected Map<String, Object> getJsErrorMap(String message, Throwable cause) {
        return Try.success(new InternalServerErrorException(message, cause))
                .map((Function<Throwable, JsError>) JsError::new)
                .flatMap(ex -> Json.convertValue(ex, TypeReferences.MAP_STRING_OBJECT))
                .getOrElseGet(ex -> Maps.newHashMap());
    }

    private String getJsErrorJson(String message) {
        return getJsError(message).toString();
    }

    private JsError getJsError(String message) {
        return new JsError(new InternalServerErrorException(message));
    }

    protected HeadersInternalRequestHeaderV2 createRequestHeader() {
        return new HeadersInternalRequestHeaderV2()
                .withContext(createHeaderContext("foo"))
                .withDataspace("default")
                .withEventName("foo:foo-bar:v1")
                .withLicensePlate("XXYY");
    }

    protected HeadersInternalResponseHeaderV2 createResponseHeader(String appName) {
        return new HeadersInternalResponseHeaderV2()
                .withContext(createHeaderContext(appName))
                .withDataspace("default")
                .withEventName("foo:foo-bar:v1")
                .withLicensePlate("XXYY-ZZZZ");
    }

    private HeaderContextV2 createHeaderContext(String appName) {
        return new HeaderContextV2()
                .withAuthzToken("Authz")
                .withEventId(uuid())
                .withOwnerId(uuid())
                .withPublisher(uuid())
                .withAppName(appName)
                .withTimestamp(utcNow());
    }

    private ModuleContext buildModuleContext() {
        return ModuleContext.builder().withApplicationId(uuid()).withAppName("test").build();
    }

    /**
     * Is script like object.
     *
     * @param v the value to consider
     * @return true for non null, unknown shape and not Proxy
     */
    private static boolean isScriptObject(Value v) {
        return
                // nullability
                !v.isNull() &&
                        // primitives
                        !v.isNumber() &&
                        !v.isBoolean() &&
                        !v.isString() &&
                        !v.isDate() &&
                        !v.isTime() &&
                        !v.isTimeZone() &&
                        !v.isDuration() &&
                        !v.isInstant() &&
                        // exceptions
                        !v.isException() &&
                        // rest
                        !v.isNativePointer() &&
                        !v.isHostObject() &&
                        // meta
                        !v.isMetaObject();
    }

    private static final Pattern STACKTRACE = Pattern.compile("at (<.+?> )?\\(?(.+?):(\\d+)(:\\d+)?\\)?");

    public static StackTraceElement parseStrackTraceElement(String element) {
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
