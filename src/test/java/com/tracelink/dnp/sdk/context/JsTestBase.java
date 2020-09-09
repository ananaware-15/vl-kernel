package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientsCache;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientsRxCache;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.graal.GraalEventContext;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Handler;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.List;
import java.util.NoSuchElementException;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

public class JsTestBase extends ContextTestHelper {
    private static Vertx vertx;
    protected static GraalContextPool contextPool;

    @Mock
    protected ContextLogger contextLogger;

    @Mock
    protected static EventBus eventBus;

    @Mock
    protected static TLOpaClient opaClient;

    @Mock
    protected static TLPolicyLoader policyLoader;

    protected DnpContextJs dnpContextJs;
    protected DnpContextRx dnpContext;

    private List<Context> allocatedContexts;

    @BeforeClass
    public static void beforeAll() {
        eventBus = PowerMockito.mock(EventBus.class);

        vertx = PowerMockito.mock(Vertx.class);
        opaClient = PowerMockito.mock(TLOpaClient.class);
        PowerMockito.when(vertx.eventBus()).thenReturn(eventBus);
        PowerMockito.doAnswer(inv -> {
            Handler<Void> handler = inv.getArgument(0);
            handler.handle(null);
            return null;
        }).when(vertx).runOnContext(any());

        contextPool = createGraalContextPool();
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

        dnpContext = (DnpContextRx) DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withConfig(defaultConfig)
                .withHeader(header)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withOpaClient(opaClient)
                .withPolicyLoader(policyLoader)
                .buildRx()
                .blockingGet();
        dnpContextJs = new DnpContextJs(dnpContext);
        allocatedContexts = Lists.newArrayList();
    }

    @After
    public void afterEach() {
        allocatedContexts.forEach(this::returnContext);
    }

    protected Context createContext() {
        Context context = contextPool.borrowContext().orElseThrow(RuntimeException::new);
        allocatedContexts.add(context);
        return context;
    }

    protected void returnContext(Context context) {
        contextPool.returnContext(context);
    }

    protected GraalEventContext createEventContext(String scriptLocation) {
        return createEventContext(dnpContextJs, scriptLocation, GraalEventContext.EVENT_HANDLER_NAME);
    }

    protected GraalEventContext createEventContext(DnpContextJs dnpContextJs,
                                                   String scriptLocation,
                                                   String handlerEntryPoint) {
        Context context = createContext();

        // Load event script into the context and return
        return Try.of(() -> Files.readString(Paths.get(scriptLocation)))
                .map(source -> context.eval(Source.create(JsUtils.LANG, source)))
                .filter(x -> context.getBindings(JsUtils.LANG).hasMember(handlerEntryPoint))
                .map(x -> new GraalEventContext(dnpContextJs, context, handlerEntryPoint))
                .recoverWith(ex -> ex instanceof NoSuchElementException
                                   ? Try.failure(new IllegalArgumentException(
                        String.format("JS file '%s' missing event handler function '%s'",
                                scriptLocation, handlerEntryPoint)))
                                   : Try.failure(ex))
                .orElseThrow(RuntimeException::new);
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

    protected ModuleContext buildModuleContext() {
        return ModuleContext.builder().withApplicationId(uuid()).withAppName("test").build();
    }

    protected static GraalContextPool createGraalContextPool() {
        return createGraalContextPool(PowerMockito.mock(ContextLogger.class));
    }

    protected static GraalContextPool createGraalContextPool(ContextLogger logger) {
        GraalEngine graalEngine = new GraalEngine(vertx, logger);
        return new GraalContextPool(graalEngine, null);
    }
}
