package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.adminutils.test.annotations.HostExport;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.appregister.TLAppScanner;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleHealthCheckConfig;
import com.tracelink.dnp.sdk.context.transport.EventClientImplTest;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.graal.ContextPoolConductor;
import com.tracelink.dnp.sdk.health.check.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.apache.commons.lang3.reflect.FieldUtils;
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
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@PrepareForTest({EnvironmentUtils.class, TLDBDelegatorsCache.class, ApplicationHealthCheck.class,
        MPFConfigRetrieverRegistry.class, KafkaProducer.class, ProducerRegistry.class})
public class JsVertxTestBase extends JsTestBase {

    protected ContextLogger contextLogger;
    private final String appName;
    private final String moduleName;
    protected ModuleContext moduleContext;
    protected DnpApplicationVerticleDelegateJs jsVerticleDelegate;
    protected io.vertx.reactivex.core.Vertx coreVertx;
    protected TLDBClientRxImpl tldbClientRx;
    protected TLApplicationVerticle parentVerticle;
    private io.vertx.core.Vertx vertx;
    private com.tracelink.dnp.utils.parser.JsonObject defaultConfig;

    @Mock
    protected TLDBDelegator tldbDelegator;

    protected JsVertxTestBase(String appName, String moduleName) {
        this.appName = appName;
        this.moduleName = moduleName;
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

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
                .thenReturn(Single.just(MPFBaseUtil.getMockAppMessageInfo()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.DECIDER_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.ACTIVITY_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getActivityMessageType()));

        when(mpfConfigRetriever.getConfigForMessageType(MPFBaseUtil.FACT_MESSAGE_TYPE))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageType()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.DECIDER_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getDeciderMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getActivityMessageService()));

        when(mpfConfigRetriever.getConfigForMessageService(MPFBaseUtil.FACT_MESSAGE_SERVICE))
                .thenReturn(Single.just(MPFBaseUtil.getFactMessageService()));
        MPFConfigRetrieverRegistry mpfConfigRetrieverRegistry = mock(MPFConfigRetrieverRegistry.class);
        when(mpfConfigRetrieverRegistry.getTlMpfConfigRetriever()).thenReturn(mpfConfigRetriever);

        mockStatic(MPFConfigRetrieverRegistry.class);
        when(MPFConfigRetrieverRegistry.getInstance()).thenReturn(mpfConfigRetrieverRegistry);

        @SuppressWarnings("unchecked")
        KafkaProducer<Object, Object> kafkaProducer = mock(KafkaProducer.class);
        mockStatic(KafkaProducer.class);
        when(KafkaProducer.create(any(io.vertx.reactivex.core.Vertx.class), anyMap())).thenReturn(kafkaProducer);

        ProducerRegistry producerRegistry = mock(ProducerRegistry.class);
        when(producerRegistry.getKafkaProducer()).thenReturn(Single.just(kafkaProducer));
        mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);

        defaultConfig = new com.tracelink.dnp.utils.parser.JsonObject();
        defaultConfig.put("initialOwner", "test");
        defaultConfig.put("initialInternalDataSpace", "test");
        defaultConfig.put("initialOutboundDataSpace", "test");
        defaultConfig.put("moduleHealthcheck",
                com.tracelink.dnp.utils.parser.JsonObject.mapFrom(new ModuleHealthCheckConfig().withMilliSecondFrequency(50))
                        .orElse(new com.tracelink.dnp.utils.parser.JsonObject()));

        moduleContext = createModuleContext();

        parentVerticle = new TLApplicationVerticle();
        this.vertx = Vertx.vertx();
        parentVerticle.init(this.vertx, Mockito.mock(Context.class));
        parentVerticle.moduleContext = moduleContext;
        parentVerticle.baseLogger = Utils.createStartUpLogger(TLApplicationVerticle.class, moduleContext);
        parentVerticle.config = new JsonObject();
        parentVerticle.vaultKeyLoader = mock(VaultKeyLoader.class);
        parentVerticle.setMessageRegistries(new MPFMessagePipelineManagerRegistry(), new TLMessageHandlerRegistry());

        ContextPoolConductor conductor = PowerMockito.mock(ContextPoolConductor.class);
        PowerMockito.when(conductor.onConfigChange(any())).thenReturn(Completable.complete());
        PowerMockito.when(conductor.getPoolForHandler(anyString())).thenAnswer(inv -> {
            String handler = inv.getArgument(0);
            return ContextPoolHelper.getGraalContextPoolForHandler(handler);
        });
        Whitebox.setInternalState(parentVerticle, conductor, TLApplicationVerticle.class);

        PolicyVerifier policyVerifier = PowerMockito.mock(PolicyVerifier.class);
        Whitebox.setInternalState(parentVerticle, policyVerifier, TLApplicationVerticle.class);

        PrefixLookupManagerVertex prefixLookupManager = PowerMockito.mock(PrefixLookupManagerVertex.class);
        Whitebox.setInternalState(parentVerticle, prefixLookupManager, TLBaseVerticle.class);

        coreVertx = new io.vertx.reactivex.core.Vertx(vertx);
        TLDBDelegatorsCache.getInstance().init(new io.vertx.reactivex.core.Vertx(vertx));
        contextLogger = UnitTestUtils.createUnitTestLogger(getClass());

        jsVerticleDelegate = PowerMockito.spy(new DnpApplicationVerticleDelegateJs(parentVerticle));
        jsVerticleDelegate.initialize(moduleContext)
                .test()
                .assertNoErrors();
        // Clearing the ApplicationHealthCheck INSTANCE in case it was already initialized.
        Try.run(() -> FieldUtils.writeDeclaredStaticField(ApplicationHealthCheck.class, "INSTANCE", null, true));
        ApplicationHealthCheck.init(vertx, contextLogger, 60000L);
    }

    @After
    public void afterEach() {
        jsVerticleDelegate.onStop()
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        parentVerticle.rxStop()
                .test()
                .awaitDone(5, TimeUnit.SECONDS);
        moduleContext = null;
        jsVerticleDelegate = null;
    }

    protected EventClient setupForEventProcessingAndGetEventClient(String eventInputName) {
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader(),
                moduleContext);
        annotationProcessor.setDeployedAt(moduleContext.getDeployedAt());

        TLAppScanner appScanner =
                new TLAppScanner(coreVertx, moduleContext, annotationProcessor, getBasePackage(), contextLogger);

        appScanner.performScan()
                .flatMapCompletable(results ->
                        jsVerticleDelegate.loadSchemasToCacheRepo(moduleContext, Lists.newArrayList())
                                .andThen(jsVerticleDelegate.registerHandlersAndAppModules(moduleContext, results)))
                .test()
                .awaitDone(25, TimeUnit.SECONDS);

        PowerMockito.mockStatic(ApplicationHealthCheck.class);
        PowerMockito.when(ApplicationHealthCheck.isHealthy(anyInt())).thenReturn(true);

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
                .withPolicyVerifier(PowerMockito.mock(PolicyVerifier.class));

        return EventClientImplTest.createClient(contextBuilder);
    }

    private ModuleContext createModuleContext() {
        return ModuleContext.builder()
                .withModuleType("javascript")
                .withApplicationId(uuid())
                .withDeployedAt(JsUtils.getJarResourceFullPath("js/" + moduleName))
                .withDeploymentName("testDep")
                .withProvider(GlobalConstants.PROMETHEUS_OWNER_ID)
                .withModuleName(moduleName)
                .withBuildName("testBuild")
                .withAppName(appName)
                .withConfigMap(defaultConfig.getMap())
                .withModuleClassLoader(this.getClass().getClassLoader())
                .build();
    }

    protected String getBasePackage() {
        return getClass().getPackageName();
    }
}
