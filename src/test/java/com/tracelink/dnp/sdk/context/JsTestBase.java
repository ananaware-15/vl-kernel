package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.transport.MessageClientBase;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({MPFConfigRetrieverRegistry.class, ProducerRegistry.class, KafkaProducer.class, MessageClientBase.class})
public class JsTestBase extends ContextTestHelper {
    protected static final long TIMEOUT = 15000;

    protected DnpContextJs dnpContextJs;
    protected DnpContextRx dnpContext;
    protected ModuleContext moduleContext;
    protected MPFS3HelperImpl mpfs3Helper;

    @SuppressWarnings({"FieldCanBeLocal", "unused"})
    private static MetricTestUtils jsMetricTestUtils;
    protected final String sourceCodeLocation;

    public JsTestBase() {
        this("");
    }

    protected JsTestBase(String sourceCodeLocation) {
        this.sourceCodeLocation = sourceCodeLocation;
    }

    @BeforeClass
    public static void beforeAll() {
        jsMetricTestUtils = new MetricTestUtils();
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        PrefixLookupManagerVertex prefixLookupManager = PowerMockito.mock(PrefixLookupManagerVertex.class);
        when(prefixLookupManager.resolveTlRegionPrefixViaRedis(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Route for different region not found.")));
        when(prefixLookupManager.resolvePrefix(any(), any()))
                .thenAnswer(inv -> {
                    HeadersInternalRequestHeaderV2 hdr = inv.getArgument(0);
                    System.out.println(hdr.getEventName());
                    String appName = hdr.getContext().getAppName();
                    return Single.just(Pair.of(hdr, appName + ":"));
                });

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
                .withPrefixLookupManager(prefixLookupManager)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler)
                .withVaultKeyLoader(mock(VaultKeyLoader.class))
                .withPolicyVerifier(mock(PolicyVerifier.class))
                .buildRx()
                .blockingGet();
        dnpContextJs = new DnpContextJs(dnpContext, moduleContext);
    }

    @After
    public void afterEach() {
        ContextPoolHelper.testPoolEmpty();
    }

    protected JsTestEntity createEntity() {
        return createEntity(dnpContextJs);
    }

    protected JsTestEntity createEntity(String funcName) {
        return createEntity(dnpContextJs, funcName);
    }

    protected JsTestEntity createEntity(DnpContextJs dnpContext) {
        return new JsTestEntity(sourceCodeLocation, ContextPoolHelper.getGraalContextPoolForHandler(), dnpContext, moduleContext);
    }

    protected JsTestEntity createEntity(DnpContextJs dnpContext, String funcName) {
        return new JsTestEntity(sourceCodeLocation, ContextPoolHelper.getGraalContextPoolForHandler(funcName), dnpContext, funcName, moduleContext);
    }

    protected HeadersInternalRequestHeaderV2 createRequestHeader() {
        return new HeadersInternalRequestHeaderV2()
                .withContextualOwner("contextOwner")
                .withContext(createHeaderContext("foo"))
                .withDataspace("default")
                .withEventName("foo:foo-bar:v1")
                .withLicensePlate("XXYY")
                .withLocalizationCode("en-US")
                .withFromMethod("pre-foo:pre-foo-bar:v1")
                .withProcessNetworkId("xyz")
                .withPartnerNetworkNodeId(uuid())
                .withBusinessObjectTypeId(uuid())
                .withStack(Map.of(
                        "0", "local|pre-foo|module-pre-foo|pre-foo-bar:v0",
                        "1", "local|pre-foo|module-pre-foo|pre-foo-bar:v1",
                        "2", "local|foo|module-foo|foo:foo-bar:v1"
                ));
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
                .withBuildName("build1")
                .withModuleName("modname")
                .withDeployedAt(".")
                .build();
    }
}
