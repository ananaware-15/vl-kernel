package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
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
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Before;
import org.junit.BeforeClass;
import org.mockito.Mock;
import org.mockito.Spy;
import org.powermock.api.mockito.PowerMockito;

import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

public class JavaTestBase extends ContextTestHelper {
    protected static final long TIMEOUT = 10000;

    protected static Vertx vertx;
    @Mock
    protected static EventBus eventBus;
    @Spy
    protected static Map<WVCacheConfigurationSettings, MemcachedClientDelegate>
            memcachedClientDelegateMap = Maps.newConcurrentMap();
    @SuppressWarnings({"FieldCanBeLocal", "unused"})
    private static MetricTestUtils metricTestUtils;
    @Mock
    protected ContextLogger contextLogger;
    protected DnpContextRx dnpContext;
    protected ModuleContext moduleContext;
    protected DnpContextBuilder dnpContextBuilder;

    @BeforeClass
    public static void beforeAll() {
        metricTestUtils = new MetricTestUtils();
        eventBus = PowerMockito.mock(EventBus.class);

        vertx = PowerMockito.mock(Vertx.class);
        PowerMockito.when(vertx.eventBus()).thenReturn(eventBus);
        PowerMockito.doAnswer(inv -> {
            Handler<Void> handler = inv.getArgument(0);
            handler.handle(null);
            return null;
        }).when(vertx).runOnContext(any());

    }

    @Before
    public void beforeEach()
            throws Exception {
        super.beforeEach();
        RxJavaPlugins.setIoSchedulerHandler(scheduler -> Schedulers.trampoline());

        contextLogger = PowerMockito.mock(ContextLogger.class);
        PrefixLookupManagerVertex prefixLookupManager = PowerMockito.mock(PrefixLookupManagerVertex.class);
        PowerMockito.when(prefixLookupManager.resolvePrefix(any(), any()))
                .thenAnswer(inv -> {
                    HeadersInternalRequestHeaderV2 hdr = inv.getArgument(0);
                    String appName = hdr.getContext().getAppName();
                    return Single.just(Pair.of(hdr, appName + ":"));
                });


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
        dnpContextBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withConfig(defaultConfig)
                .withHeader(header)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withPrefixLookupManager(prefixLookupManager)
                .withVertx(vertx)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler)
                .withVaultKeyLoader(mock(VaultKeyLoader.class))
                .withPolicyVerifier(mock(PolicyVerifier.class));
        dnpContext = (DnpContextRx) dnpContextBuilder
                .buildRx()
                .blockingGet();
    }


    protected HeadersInternalRequestHeaderV2 createRequestHeader() {
        return new HeadersInternalRequestHeaderV2()
                .withContext(createHeaderContext("foo"))
                .withDataspace("default")
                .withEventName("foo:foo-bar:v1")
                .withLicensePlate("XXYY")
                .withFromMethod("pre-foo:pre-foo-bar:v1")
                .withLocalizationCode("en-US")
                .withProcessNetworkId("xyz");
    }

    protected HeadersInternalResponseHeaderV2 createResponseHeader(String appName) {
        return new HeadersInternalResponseHeaderV2()
                .withContext(createHeaderContext(appName))
                .withDataspace("default")
                .withEventName("foo:foo-bar:v1")
                .withLicensePlate("XXYY-ZZZZ")
                .withProcessNetworkId("xyz");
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
                .withDeployedAt(".")
                .build();
    }
}
