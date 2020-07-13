package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientsCache;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientsRxCache;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.junit.Before;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static com.tracelink.dnp.utils.ResourceUtils.loadResource;
import static org.mockito.ArgumentMatchers.anyString;

public class JsTestBase extends ContextTestHelper {
    protected static final String LANG = "js";

    @Mock
    protected ContextLogger contextLogger;

    @Mock
    protected EventBus eventBus;

    protected DnpContextRx dnpContext;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        contextLogger = PowerMockito.mock(ContextLogger.class);
        Vertx vertx = PowerMockito.mock(Vertx.class);
        eventBus = PowerMockito.mock(EventBus.class);
        PowerMockito.when(vertx.eventBus()).thenReturn(eventBus);

        PrefixLookupManager prefixLookupManager = PowerMockito.mock(PrefixLookupManager.class);
        PowerMockito.when(prefixLookupManager.getPrefix(anyString(), anyString(), anyString())).thenReturn(Single.just("prefix:"));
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
    }

    protected static Context createContext() {
        final Context.Builder builder = Context.newBuilder("js")
                .allowAllAccess(true)
                .allowCreateThread(false)
                .allowHostClassLoading(false)
                .allowHostClassLookup(x -> true)
                .option("js.intl-402", "true");

        // allow specifying the custom ecma version
        builder.option("js.ecmascript-version", System.getProperty("js.ecmascript-version", "2019"));

        Context context = builder.build();
        context.eval(Source.create(LANG, loadResource("/js/polyfill/json.js")));
        context.eval(Source.create(LANG, loadResource("/js/polyfill/createPromise.js")));

        return context;
    }

    protected HeadersInternalRequestHeaderV2 createRequestHeader() {
        return new HeadersInternalRequestHeaderV2()
                .withContext(createHeaderContext())
                .withDataspace("default")
                .withEventName("foo:foo-bar:v1")
                .withLicensePlate("XXYY");
    }

    protected HeadersInternalResponseHeaderV2 createResponseHeader() {
        return new HeadersInternalResponseHeaderV2()
                .withContext(createHeaderContext())
                .withDataspace("default")
                .withEventName("foo:foo-bar:v1")
                .withLicensePlate("XXYY-ZZZZ");
    }

    private HeaderContextV2 createHeaderContext() {
        return new HeaderContextV2()
                .withAuthzToken("Authz")
                .withEventId(uuid())
                .withOwnerId(uuid())
                .withPublisher(uuid())
                .withAppName("foo")
                .withTimestamp(utcNow());
    }

    private ModuleContext buildModuleContext() {
        return ModuleContext.builder().withApplicationId(uuid()).withAppName("test").build();
    }
}
