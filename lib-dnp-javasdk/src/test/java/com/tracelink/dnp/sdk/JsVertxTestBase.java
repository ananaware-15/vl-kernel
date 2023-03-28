package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.test.annotations.HostExport;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.appregister.TLAppScanner;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLToggleCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ModuleCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleHealthCheckConfig;
import com.tracelink.dnp.sdk.context.transport.EventClientImplTest;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.graal.ContextPoolConductor;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.reflect.Whitebox;

import java.lang.annotation.Annotation;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@PrepareForTest({EnvironmentUtils.class, TLDBDelegatorsCache.class,
        MPFConfigRetriever.class, KafkaProducer.class, ProducerRegistry.class, MPFPayloadScanner.class})
public class JsVertxTestBase extends JsTestBase {

    private final String appName;
    private final String moduleName;
    protected DnpApplicationVerticleDelegateJs jsVerticleDelegate;
    protected io.vertx.reactivex.core.Vertx coreVertx;
    protected TLDBClientRxImpl tldbClientRx;
    protected TLApplicationVerticle parentVerticle;
    private io.vertx.core.Vertx vertx;

    @Mock
    protected TLDBDelegator tldbDelegator;

    protected JsVertxTestBase(String appName, String moduleName) {
        this.appName = appName;
        this.moduleName = moduleName;
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        MPFTestBaseHelper.initMetricsMocks();

        List<Class<? extends Annotation>> allowAccess = Collections.singletonList(HostExport.class);
        Whitebox.setInternalState(ContextPoolConductor.class, "ALLOW_ACCESS", allowAccess);

        tldbDelegator = prepareMockTLDBClient();
        Mockito.when(tldbDelegator.setCacheAdapter(any(TLDBClientRxCacheAdapter.class))).thenReturn(tldbDelegator);
        tldbClientRx = PowerMockito.mock(TLDBClientRxImpl.class);
        PowerMockito.whenNew(TLDBClientRxImpl.class).withAnyArguments().thenReturn(tldbClientRx);
        PowerMockito.when(tldbClientRx.setContext(any())).thenReturn(tldbClientRx);
        PowerMockito.when(tldbClientRx.setModuleContext(any())).thenReturn(tldbClientRx);
        PowerMockito.when(tldbClientRx.setRedisClient(any())).thenReturn(tldbClientRx);
        PowerMockito.when(tldbClientRx.setWvFactGenerationConfig(any())).thenReturn(tldbClientRx);
        PowerMockito.when(tldbClientRx.setAccessControlContext(any(TLAuthzTokenClient.class), anyBoolean(), anySet())).thenReturn(tldbClientRx);
        PowerMockito.when(tldbClientRx.initProcessorChain()).thenReturn(tldbClientRx);

        MPFConfigRetriever mpfConfigRetriever = Mockito.mock(MPFConfigRetriever.class);
        when(mpfConfigRetriever.getConfigForAppMesssageInfo(anyString()))
                .thenReturn(Maybe.just(MPFBaseUtil.getMockAppMessageInfo()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getActivityMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.DECIDER_RESPONSE_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderResponseMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.ACTIVITY_RESPONSE_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getActivityResponseMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.FACT_V1_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getFactV1MessageType()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getActivityMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.FACT_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageService()));

        mockStatic(MPFConfigRetriever.class);
        when(MPFConfigRetriever.getInstance()).thenReturn(mpfConfigRetriever);

        MPFPayloadScanner.init(moduleContext);

        @SuppressWarnings("unchecked")
        KafkaProducer<Object, Object> kafkaProducer = mock(KafkaProducer.class);
        mockStatic(KafkaProducer.class);
        when(KafkaProducer.create(any(io.vertx.reactivex.core.Vertx.class), anyMap())).thenReturn(kafkaProducer);

        KafkaProducer<Object, String> kafkaProducer2 = mock(KafkaProducer.class);
        ProducerRegistry producerRegistry = mock(ProducerRegistry.class);
        when(producerRegistry.getKafkaProducer()).thenReturn(Single.just(kafkaProducer2));
        mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);

        parentVerticle = new TLApplicationVerticle();
        this.vertx = Vertx.vertx();
        parentVerticle.init(this.vertx, Mockito.mock(Context.class));
        parentVerticle.moduleContext = moduleContext;
        parentVerticle.baseLogger = Utils.createStartUpLogger(TLApplicationVerticle.class, moduleContext);
        parentVerticle.config = new JsonObject();
        parentVerticle.vaultKeyLoader = TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER;
        parentVerticle.setMessageRegistries(new MPFMessagePipelineManagerRegistry(), new TLMessageHandlerRegistry());

        ApplicationCoordinator applicationCoordinator = ApplicationCoordinator.builder()
                .withVertx(parentVerticle.getRxVertx())
                .withModuleContext(moduleContext)
                .withMessenger(parentVerticle.getMessenger())
                .withFileSystem(fileSystem)
                .withLogger(contextLogger)
                .build()
                .get();
        parentVerticle.setApplicationCoordinator(applicationCoordinator);
        parentVerticle.setJavaScriptLanguage(Language.JavaScriptLegacy);

        ContextPoolConductor conductor = ContextPoolHelper.createConductor();
        Whitebox.setInternalState(parentVerticle, conductor, TLApplicationVerticle.class);

        PolicyVerifier policyVerifier = PowerMockito.mock(PolicyVerifier.class);
        Whitebox.setInternalState(parentVerticle, policyVerifier, TLApplicationVerticle.class);

        PrefixLookupManagerVertex prefixLookupManager = PowerMockito.mock(PrefixLookupManagerVertex.class);
        Whitebox.setInternalState(parentVerticle, prefixLookupManager, TLBaseVerticle.class);

        coreVertx = new io.vertx.reactivex.core.Vertx(vertx);
        TLDBDelegatorsCache.getInstance().init(new io.vertx.reactivex.core.Vertx(vertx));

        TLCircuitBreaker tlCircuitBreaker = PowerMockito.mock(TLCircuitBreaker.class);
        TLToggleCircuitBreaker tlToggleCircuitBreaker = PowerMockito.mock(TLToggleCircuitBreaker.class);

        ModuleCircuitBreakerRegistry registry = PowerMockito.mock(ModuleCircuitBreakerRegistry.class);
        PowerMockito.when(registry.getCircuitBreaker(anyString())).thenReturn(tlCircuitBreaker);
        PowerMockito.when(registry.getCustomCircuitBreaker(anyString(), any(), any(), anyBoolean())).thenReturn(tlToggleCircuitBreaker);
        Whitebox.setInternalState(parentVerticle, registry, TLBaseVerticle.class);

        jsVerticleDelegate = PowerMockito.spy(new DnpApplicationVerticleDelegateJs(parentVerticle));
        jsVerticleDelegate.initialize(moduleContext)
                .test()
                .assertNoErrors();

        mockStatic(MPFPayloadScanner.class);
        MPFPayloadScanner mpfPayloadScanner = mock(MPFPayloadScanner.class);
        when(mpfPayloadScanner.getPreSignedUrlFields(any(EventClientRx.class), anyString()))
                .thenReturn(Single.just(Collections.emptyList()));
        when(MPFPayloadScanner.getInstance()).thenReturn(mpfPayloadScanner);
    }

    @After
    public void afterEach() {
        super.afterEach();
        if (jsVerticleDelegate != null) {
            jsVerticleDelegate.onStop()
                    .test()
                    .awaitDone(5, TimeUnit.SECONDS);
        }
        parentVerticle.rxStop()
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        moduleContext = null;
        jsVerticleDelegate = null;
    }

    protected EventClient setupForEventProcessingAndGetEventClient(String eventInputName) {
        return setupForEventProcessingAndGetEventClient(eventInputName, Language.JavaScriptLegacy);
    }

    protected EventClient setupForEventProcessingAndGetEventClient(String eventInputName, Language language) {
        parentVerticle.setJavaScriptLanguage(language);
        TLAppScanner appScanner = new TLAppScanner(moduleContext, contextLogger, null, "");
        appScanner.performScan()
                .flatMapCompletable(results ->
                        jsVerticleDelegate.loadSchemasToCacheRepo(moduleContext, Lists.newArrayList())
                                .andThen(jsVerticleDelegate.registerHandlersAndAppModules(moduleContext, results)))
                .test()
                .awaitDone(25, TimeUnit.SECONDS);

        PrefixLookupManagerVertex prefixLookupManager = PowerMockito.mock(PrefixLookupManagerVertex.class);
        PowerMockito.when(prefixLookupManager.resolveTlRegionPrefixViaRedis(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Route for different region not found.")));
        PowerMockito.when(prefixLookupManager.resolvePrefix(any(), any()))
                .thenAnswer(inv -> {
                    HeadersInternalRequestHeaderV2 hdr = inv.getArgument(0);
                    return Single.just(Pair.of(hdr, moduleContext.getPrefix()));
                });

        DnpContextBuilder contextBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.JS)
                .withModuleContext(moduleContext)
                .withHeader(createRequestHeader(eventInputName))
                .withLogger(contextLogger)
                .withConfig(defaultConfig)
                .withVertx(jsVerticleDelegate.getVertex())
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler)
                .withPrefixLookupManager(prefixLookupManager)
                .withVaultKeyLoader(TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER)
                .withPolicyVerifier(PowerMockito.mock(PolicyVerifier.class));

        return EventClientImplTest.createClient(contextBuilder);
    }

    @Override
    protected com.tracelink.dnp.utils.parser.JsonObject getDefaultConfig() {
        var config = new com.tracelink.dnp.utils.parser.JsonObject();
        config.put("initialOwner", "test");
        config.put("initialInternalDataSpace", "test");
        config.put("initialOutboundDataSpace", "test");
        config.put("moduleHealthcheck",
                com.tracelink.dnp.utils.parser.JsonObject.mapFrom(new ModuleHealthCheckConfig().withMilliSecondFrequency(100))
                        .orElse(new com.tracelink.dnp.utils.parser.JsonObject()));

        return config;
    }

    @Override
    protected ModuleContext buildModuleContext(com.tracelink.dnp.utils.parser.JsonObject moduleConfig) {
        return ModuleContext.builder()
                .withModuleType("javascript")
                .withApplicationId(uuid())
                .withDeployedAt(JsUtils.getJarResourceFullPath("js/" + moduleName))
                .withDeploymentName("testDep")
                .withProvider(GlobalConstants.PROMETHEUS_OWNER_ID)
                .withModuleName(moduleName)
                .withBuildName("testBuild")
                .withAppName(appName)
                .withConfigMap(moduleConfig.getMap())
                .withModuleClassLoader(this.getClass().getClassLoader())
                .build();
    }

    protected String getBasePackage() {
        return getClass().getPackageName();
    }
}
