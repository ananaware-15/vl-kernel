package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.graal.FileMonitor;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalContextPoolBuilder;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Handler;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.graalvm.polyglot.Context;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.mockito.Spy;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;
import java.util.function.ToDoubleFunction;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({MPFConfigRetrieverRegistry.class, ProducerRegistry.class, KafkaProducer.class, DefaultMetricRegistry.class})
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

    @SuppressWarnings({"FieldCanBeLocal", "unused"})
    private static MetricTestUtils metricTestUtils;
    private final String sourceCodeLocation;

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
        FileMonitor.getInstance().initialize(PowerMockito.mock(io.vertx.core.Vertx.class), ".", contextLogger);

        PrefixLookupManager prefixLookupManager = PowerMockito.mock(PrefixLookupManager.class);
        PowerMockito.when(prefixLookupManager.getPrefix(anyString(), anyString(), anyString()))
                .thenAnswer(inv -> {
                    String appName = inv.getArgument(0);
                    return Single.just(appName + ":");
                });

        PrefixLookupRegistry.setPrefixLookupManager(prefixLookupManager);

        TLDBDelegatorsCache.getInstance().init(vertx);

        MPFConfigRetriever mpfConfigRetriever = mock(MPFConfigRetriever.class);
        MPFConfigRetrieverRegistry mpfConfigRetrieverRegistry = mock(MPFConfigRetrieverRegistry.class);
        when(mpfConfigRetrieverRegistry.getTlMpfConfigRetriever()).thenReturn(mpfConfigRetriever);

        mockStatic(MPFConfigRetrieverRegistry.class);
        when(MPFConfigRetrieverRegistry.getInstance()).thenReturn(mpfConfigRetrieverRegistry);

        KafkaProducer kafkaProducer = mock(KafkaProducer.class);
        mockStatic(KafkaProducer.class);
        when(KafkaProducer.create(any(Vertx.class), anyMap())).thenReturn(kafkaProducer);

        ProducerRegistry producerRegistry = mock(ProducerRegistry.class);
        when(producerRegistry.getKafkaProducer()).thenReturn(Single.just(kafkaProducer));
        mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);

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
        return new JsTestEntity(sourceCodeLocation, contextPool, dnpContext);
    }

    protected JsTestEntity createEntity(DnpContextJs dnpContext, String funcName) {
        return new JsTestEntity(sourceCodeLocation, contextPool, dnpContext, funcName);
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
        return ModuleContext.builder().withApplicationId(uuid()).withAppName("test").withDeployedAt(".").build();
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
                .build(GraalContextPoolBuilder.PoolType.BOTTOMLESS);
    }
}
