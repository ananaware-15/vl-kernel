package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.headers.membership.CompanyMembershipImpl;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalContextPoolBuilder;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.ConsoleContextLogger;
import com.tracelink.dnp.sdk.utils.LocalFileSystem;
import com.tracelink.dnp.sdk.utils.SchedulerHolder;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.reactivex.Single;
import io.vertx.core.Handler;
import io.vertx.core.file.FileSystem;
import io.vertx.reactivex.RxHelper;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.*;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({MPFConfigRetrieverRegistry.class, ProducerRegistry.class, KafkaProducer.class, MessageClientBase.class, TLAuthzTokenFactory.class})
public class JsTestBase extends ContextTestHelper {
    protected static final long TIMEOUT = 10000;

    protected static Vertx vertx;
    protected static GraalContextPool contextPool;

    @Mock
    protected ContextLogger contextLogger;

    @Mock
    protected static EventBus eventBus;

    @Mock
    protected static TLOpaClient opaClient;

    @Mock
    protected static TLPolicyLoader policyLoader;

    @Spy
    protected static Map<WVCacheConfigurationSettings, MemcachedClientDelegate>
        memcachedClientDelegateMap = Maps.newConcurrentMap();

    protected DnpContextJs dnpContextJs;
    protected DnpContextRx dnpContext;
    protected ModuleContext moduleContext;
    protected MPFS3HelperImpl mpfs3Helper;
    protected static SchedulerHolder holder;

    @SuppressWarnings({"FieldCanBeLocal", "unused"})
    private static MetricTestUtils metricTestUtils;
    protected final String sourceCodeLocation;

    public JsTestBase() {
        this("");
    }

    protected JsTestBase(String sourceCodeLocation) {
        this.sourceCodeLocation = sourceCodeLocation;
    }

    @BeforeClass
    public static void beforeAll() {
        metricTestUtils = new MetricTestUtils();
        eventBus = PowerMockito.mock(EventBus.class);
        when(eventBus.unregisterCodec(anyString())).thenReturn(eventBus);
        when(eventBus.registerCodec(any())).thenReturn(eventBus);

        FileSystem fs = new LocalFileSystem();

        io.vertx.core.Vertx delegate = PowerMockito.mock(io.vertx.core.Vertx.class);
        when(delegate.fileSystem()).thenReturn(fs);

        vertx = PowerMockito.mock(Vertx.class);
        when(vertx.getDelegate()).thenReturn(delegate);
        VertxUtils.getInstance().init(vertx);

        opaClient = PowerMockito.mock(TLOpaClient.class);
        when(vertx.eventBus()).thenReturn(eventBus);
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
        TestUtils.setupThreading();

        var logger = new ConsoleContextLogger(this.getClass().getSimpleName());
        contextLogger = Mockito.spy(logger);

        PrefixLookupManagerVertex prefixLookupManager = PowerMockito.mock(PrefixLookupManagerVertex.class);
        when(prefixLookupManager.resolvePrefix(any(), any()))
                .thenAnswer(inv -> {
                    HeadersInternalRequestHeaderV2 hdr = inv.getArgument(0);
                    String appName = hdr.getContext().getAppName();
                    return Single.just(Pair.of(hdr, appName + ":"));
                });

        PrefixLookupRegistry.setPrefixLookupManager(prefixLookupManager);

        TLDBDelegatorsCache.getInstance().init(vertx);

        mpfs3Helper = mock(MPFS3HelperImpl.class);
        whenNew(MPFS3HelperImpl.class).withAnyArguments().thenReturn(mpfs3Helper);

        JsonObject defaultConfig = new JsonObject();
        defaultConfig.put("initialOwner", "test");
        defaultConfig.put("initialInternalDataSpace", "test");
        defaultConfig.put("initialOutboundDataSpace", "test");

        HeadersInternalRequestHeaderV2 header = createRequestHeader();
        moduleContext = buildModuleContext();

        dnpContext = (DnpContextRx) DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withConfig(defaultConfig)
                .withHeader(header)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withOpaClient(opaClient)
                .withPolicyLoader(policyLoader)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .buildRx()
                .blockingGet();
        dnpContextJs = new DnpContextJs(dnpContext, moduleContext);
    }

    @AfterClass
    public static void afterAll() {
        Map<String, Object> stats = contextPool.getStats();
        assertThat(stats.get("numActive"), is(0));
    }

    protected GraalContext createContext() {
        return contextPool.borrowContext().orElseThrow(RuntimeException::new);
    }

    protected void returnContext(GraalContext context) {
        contextPool.returnContext(context);
    }

    protected JsTestEntity createEntity() {
        return createEntity(dnpContextJs);
    }

    protected JsTestEntity createEntity(String funcName) {
        return createEntity(dnpContextJs, funcName);
    }

    protected JsTestEntity createEntity(DnpContextJs dnpContext) {
        return new JsTestEntity(sourceCodeLocation, contextPool, dnpContext, moduleContext);
    }

    protected JsTestEntity createEntity(DnpContextJs dnpContext, String funcName) {
        return new JsTestEntity(sourceCodeLocation, contextPool, dnpContext, funcName, moduleContext);
    }

    protected HeadersInternalRequestHeaderV2 createRequestHeader() {
        return new HeadersInternalRequestHeaderV2()
                .withContextualOwner("contextOwner")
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
        return ModuleContext.builder().withApplicationId(uuid()).withAppName("test")
                .withModuleName("mod")
                .withManifestId("manid")
                .withBuildName("build1")
                .withModuleName("modname")
                .withDeployedAt(".")
                .build();
    }

    protected static GraalContextPool createGraalContextPool() {
        return createGraalContextPool(PowerMockito.mock(ContextLogger.class));
    }

    protected static GraalContextPool createGraalContextPool(ContextLogger logger) {
        GraalEngine graalEngine = new GraalEngine(vertx, logger);
        ModuleContext moduleContext = ModuleContext.builder().withApplicationId(uuid()).withAppName("test").withDeployedAt(".").build();
        return GraalContextPool.builder()
                .withEngine(graalEngine)
                .withModuleContext(moduleContext)
                .withName("unit-test")
                .withLogger(logger)
                .build(GraalContextPoolBuilder.PoolType.BOTTOMLESS);
    }
}
