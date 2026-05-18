package com.tracelink.dnp.sdk;

import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.appregister.TLAppScanner;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.worldview.extensible.CustomPersisterRegistry;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.VerticleMessengerBuilder;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.micrometer.backends.BackendRegistries;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.notNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "javax.net.ssl.*", "org.xml.*", "javax.management.*", "sun.security.ssl.*"})
@PrepareForTest({Schedulers.class, BackendRegistries.class, RedisClientHolder.class, FeatureToggleClient.class, DnpApplicationVerticleDelegate.class})
public class DnpBaseApplicationVerticleDelegateTest extends ContextTestHelper {

    private static final String MODULE_NAME = "module-qe";
    private static final String APP_NAME = "qe";

    @Override
    public void beforeEach() throws Exception {
        super.beforeEach();
        mockFeatureToggleClient();
        when(redisClient.rxGetHashFieldValue(eq("GLOBAL_MESSAGE_FLOW_SERVICES"), anyString()))
                .thenReturn(Single.just("[mockedMessageServiceFQN]"));
        when(FeatureToggleClient.initialize(any(DnpContextRx.class))).thenReturn(Completable.complete());
        when(FeatureToggleClient.initialize(any(DnpContext.class))).thenReturn(Try.success(mock(DnpContext.class)));
    }

    @Test
    public void testCreateStartupHeaders() {
        defaultConfig.put("initialOutboundDataSpace", "default");
        defaultConfig.put("initialOwner", GlobalConstants.PROMETHEUS_OWNER_ID);

        TLApplicationVerticle parentVerticle = createTLApplicationVerticle();

        DnpBaseApplicationVerticleDelegate delegate = new DnpApplicationVerticleDelegate(parentVerticle);
        HeadersInternalRequestHeaderV2 headers = delegate.createStartupHeaders(moduleContext, defaultConfig);
        assertEquals(moduleContext.getApplicationName(), headers.getContext().getAppName());
        assertEquals("", headers.getContext().getAuthzToken());
        assertEquals(GlobalConstants.PROMETHEUS_OWNER_ID, headers.getContext().getOwnerId());
        assertEquals("default", headers.getDataspace());
        assertEquals(delegate.defaultLogger.getLicensePlate(), headers.getLicensePlate());
    }

    @Test
    public void testRegisterHandlersAndAppModulesRx() {
        String deployedAt = "src/test/java/com/tracelink/dnp/sdk/appregister/testCases/dnprx";
        ModuleContext moduleContext = createModuleContext(deployedAt);
        VerticleMessenger messenger = VerticleMessengerBuilder.builder()
                .withModuleContext(moduleContext).build(getClass());
        TLApplicationVerticle verticle = spy(createTLApplicationVerticle(moduleContext, messenger));

        ModuleCollection.addItems(moduleContext,
                new MetricRegistry(moduleContext),
                verticle.getMessenger(),
                verticle.getCircuitBreakerRegistry());

        DnpApplicationVerticleDelegateRx delegateRx = new DnpApplicationVerticleDelegateRx(verticle);
        delegateRx.initialize(moduleContext)
                .test()
                .assertNoErrors();

        TLAppScanner appScanner = new TLAppScanner(moduleContext, contextLogger, null, "");
        appScanner.performScan()
                .flatMapCompletable(results -> delegateRx.registerHandlersAndAppModules(moduleContext, results))
                .doOnComplete(() -> {
                    assertThat(delegateRx.appModules.size(), is(1));
                    assertThat(delegateRx.eventProcessors.size(), is(7));
                    assertThat(delegateRx.messageProcessors.size(), is(7));
                    assertThat(delegateRx.errorMessageProcessors.size(), is(2));
                    assertThat(delegateRx.conditions.size(), is(1));
                    assertThat(delegateRx.transitions.size(), is(1));
                    // 1 for startup, 7 event processors, 3 message processors, 2 error processors.
                    Mockito.verify(verticle, Mockito.times(17)).getMemcachedClientDelegateMap();
                    verify(MPFConfigRetriever.getInstance(), times(1)).setTlContext(notNull());
                    verify(MPFConfigRetriever.getInstance(), times(1)).startFeatureFlagRefreshIfNeeded();
                    verifyStatic(FeatureToggleClient.class, times(1));
                    FeatureToggleClient.initialize((DnpContextRx) argThat(arg -> arg instanceof DnpContextRx));
                })
                .test()
                .assertNoErrors();
    }

    /**
     * Covers the RX custom persister registry initialization use case without
     * relying on handler registration.
     */
    @Test
    public void testRegisterHandlersAndAppModulesRx_initializesCustomPersisterRegistry() throws Exception {
        String deployedAt = "src/test/java/com/tracelink/dnp/sdk/appregister/testCases/dnprx";
        ModuleContext moduleContext = createModuleContext(deployedAt);
        VerticleMessenger messenger = VerticleMessengerBuilder.builder()
                .withModuleContext(moduleContext).build(getClass());
        TLApplicationVerticle verticle = spy(createTLApplicationVerticle(moduleContext, messenger));

        ModuleCollection.addItems(moduleContext,
                new MetricRegistry(moduleContext),
                verticle.getMessenger(),
                verticle.getCircuitBreakerRegistry());

        DnpApplicationVerticleDelegateRx delegateRx = new DnpApplicationVerticleDelegateRx(verticle);
        delegateRx.initialize(moduleContext)
                .test()
                .assertNoErrors();

        TLAppScanner appScanner = new TLAppScanner(moduleContext, contextLogger, null, "");
        TLAppScannerResults scannerResults = TLAppScannerResultsHelper.getSubset(appScanner.performScan().blockingGet(),
                DnpApplicationVerticleDelegateRx.class);
        Whitebox.invokeMethod(delegateRx, "initCustomPersisterRegistry", moduleContext, scannerResults);

        Single.fromCallable(() -> ModuleCollection.getItem(moduleContext, CustomPersisterRegistry.class))
                .doOnSuccess(registry -> {
                    assertThat(registry == null, is(false));
                    assertThat(registry.getRequired("LSC_SOM") == null, is(false));
                    assertThat(registry.getRequired("LSC_SNX") == null, is(false));
                })
                .test()
                .assertNoErrors();
    }

    /**
     * Covers the JavaScript module registration use case where custom
     * persisters declared in module information should initialize the
     * module-scoped registry.
     */
    @Test
    public void testRegisterHandlersAndAppModulesJs_initializesCustomPersisterRegistry() {
        String deployedAt = "src/test/java/com/tracelink/dnp/sdk/appregister/testCases/js";
        ModuleContext moduleContext = createJsModuleContext(deployedAt);
        VerticleMessenger messenger = VerticleMessengerBuilder.builder()
                .withModuleContext(moduleContext).build(getClass());
        TLApplicationVerticle verticle = spy(createTLApplicationVerticle(moduleContext, messenger));

        ModuleCollection.addItems(moduleContext,
                new MetricRegistry(moduleContext),
                verticle.getMessenger(),
                verticle.getCircuitBreakerRegistry());

        DnpApplicationVerticleDelegateJs delegateJs = new DnpApplicationVerticleDelegateJs(verticle);
        TLAppScanner appScanner = new TLAppScanner(moduleContext, contextLogger, null, "");
        TLAppScannerResults scannerResults = TLAppScannerResultsHelper.getSubset(appScanner.performScan().blockingGet(),
                DnpApplicationVerticleDelegateJs.class);
        delegateJs.setScannerResults(scannerResults);
        delegateJs.initialize(moduleContext)
                .test()
                .assertNoErrors();

        Single.fromCallable(() -> ModuleCollection.getItem(moduleContext, CustomPersisterRegistry.class))
                .doOnSuccess(registry -> {
                    assertThat(registry == null, is(false));
                    assertThat(registry.getRequired("LSC_SOM") == null, is(false));
                    assertThat(registry.getRequired("LSC_SNX") == null, is(false));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testRegisterHandlersAndAppModulesNonRx() {
        String deployedAt = "src/test/java/com/tracelink/dnp/sdk/appregister/testCases/dnp";
        ModuleContext moduleContext = createModuleContext(deployedAt);
        VerticleMessenger messenger = VerticleMessengerBuilder.builder()
                .withModuleContext(moduleContext).build(getClass());
        TLApplicationVerticle verticle = spy(createTLApplicationVerticle(moduleContext, messenger));

        ModuleCollection.addItems(moduleContext,
                new MetricRegistry(moduleContext),
                verticle.getMessenger(),
                verticle.getCircuitBreakerRegistry());

        DnpApplicationVerticleDelegate delegateNonRx = new DnpApplicationVerticleDelegate(verticle);
        delegateNonRx.initialize(moduleContext)
                .test()
                .assertNoErrors();

        TLAppScanner appScanner = new TLAppScanner(moduleContext, contextLogger, null, "");
        appScanner.performScan()
                .flatMapCompletable(results -> delegateNonRx.registerHandlersAndAppModules(moduleContext, results))
                .doOnComplete(() -> {
                    assertThat(delegateNonRx.appModules.size(), is(1));
                    assertThat(delegateNonRx.eventProcessors.size(), is(1));
                    assertThat(delegateNonRx.messageProcessors.size(), is(4));
                    assertThat(delegateNonRx.errorMessageProcessors.size(), is(1));
                    assertThat(delegateNonRx.conditions.size(), is(0));
                    assertThat(delegateNonRx.transitions.size(), is(0));
                    // 1 for startup, 1 event processors, 3 message processors, 1 error processors.
                    Mockito.verify(verticle, Mockito.times(7)).getMemcachedClientDelegateMap();
                    verify(MPFConfigRetriever.getInstance(), times(1)).setTlContext(notNull());
                    verify(MPFConfigRetriever.getInstance(), times(1)).startFeatureFlagRefreshIfNeeded();
                    verifyStatic(FeatureToggleClient.class, times(1));
                    FeatureToggleClient.initialize((DnpContext) argThat(arg -> arg instanceof DnpContext));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testRegisterHandlersAndAppModulesJs() {
        String deployedAt = "src/test/java/com/tracelink/dnp/sdk/appregister/testCases/js";
        ModuleContext moduleContext = createJsModuleContext(deployedAt);
        VerticleMessenger messenger = VerticleMessengerBuilder.builder()
                .withModuleContext(moduleContext).build(getClass());
        TLApplicationVerticle verticle = spy(createTLApplicationVerticle(moduleContext, messenger));

        ModuleCollection.addItems(moduleContext,
                new MetricRegistry(moduleContext),
                verticle.getMessenger(),
                verticle.getCircuitBreakerRegistry());

        DnpApplicationVerticleDelegateJs delegateJs = new DnpApplicationVerticleDelegateJs(verticle);
        TLAppScanner appScanner = new TLAppScanner(moduleContext, contextLogger, null, "");
        TLAppScannerResults scannerResults = TLAppScannerResultsHelper.getSubset(appScanner.performScan().blockingGet(),
                DnpApplicationVerticleDelegateJs.class);
        delegateJs.setScannerResults(scannerResults);
        delegateJs.initialize(moduleContext)
                .test()
                .assertNoErrors();

        Single.just(scannerResults)
                .flatMapCompletable(results -> delegateJs.registerHandlersAndAppModules(moduleContext, results))
                .doOnComplete(() -> {
                    assertThat(delegateJs.appModules.size(), is(1));
                    assertThat(delegateJs.eventProcessors.size(), is(1));
                    assertThat(delegateJs.messageProcessors.size(), is(4));
                    assertThat(delegateJs.errorMessageProcessors.size(), is(1));
                    assertThat(delegateJs.conditions.size(), is(0));
                    assertThat(delegateJs.transitions.size(), is(0));
                    // 1 for startup, 1 event processors, 3 message processors, 1 error processors
                    // + 1 more call since the JS delegate overrides onInitialize leading to createStartupContext called which leads to getMemcachedClientDelegateMap called 1 more time
                    Mockito.verify(verticle, Mockito.times(8)).getMemcachedClientDelegateMap();
                    verify(MPFConfigRetriever.getInstance(), times(1)).setTlContext(notNull());
                    verify(MPFConfigRetriever.getInstance(), times(1)).startFeatureFlagRefreshIfNeeded();
                    verifyStatic(FeatureToggleClient.class, times(1));
                    // js context is converted to rx before FeatureToggleClient.initialize
                    FeatureToggleClient.initialize((DnpContextRx) argThat(arg -> arg instanceof DnpContextRx));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testRegisterHandlersAndAppModules_unknownContextType() {
        String deployedAt = "src/test/java/com/tracelink/dnp/sdk/appregister/testCases/dnprx";
        ModuleContext moduleContext = createModuleContext(deployedAt);
        VerticleMessenger messenger = VerticleMessengerBuilder.builder().withModuleContext(moduleContext).build(getClass());

        TLApplicationVerticle verticle = createTLApplicationVerticle(moduleContext, messenger);
        DnpApplicationVerticleDelegate delegate = PowerMockito.spy(new DnpApplicationVerticleDelegate(verticle));
        TLContext mockContext = mock(TLContext.class);
        PowerMockito.doReturn(Maybe.just(mockContext)).when(delegate).createStartupContext(eq(moduleContext), any(JsonObject.class), any(ContextLogger.class));

        delegate.registerHandlersAndAppModules(moduleContext, mock(TLAppScannerResults.class))
                .test()
                .assertError(RuntimeException.class)
                .assertErrorMessage(String.format("Unknown Context type: %s. It should be one of: %s, %s or %s",
                        mockContext.getClass().getName(), DnpContextRx.class.getName(),
                        DnpContext.class.getName(), DnpContextJs.class.getName()));
    }

    @Test
    public void testCreateMessageHandlerRegistry() {
        String deployedAt = "src/test/java/com/tracelink/dnp/sdk/appregister/testCases/dnprx";
        ModuleContext moduleContext = createModuleContext(deployedAt);
        VerticleMessenger messenger = VerticleMessengerBuilder.builder()
                .withModuleContext(moduleContext).build(getClass());
        TLApplicationVerticle verticle = spy(createTLApplicationVerticle(moduleContext, messenger));

        ModuleCollection.addItems(moduleContext,
                new MetricRegistry(moduleContext),
                verticle.getMessenger(),
                verticle.getCircuitBreakerRegistry());
        Whitebox.setInternalState(verticle, "messageHandlerRegistry", (TLMessageHandlerRegistry) null);
        DnpApplicationVerticleDelegateRx delegateRx = new DnpApplicationVerticleDelegateRx(verticle);
        delegateRx.initialize(moduleContext)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testErrorRetrievingTransactionRunttimeServiceFromRedis() {
        String deployedAt = "src/test/java/com/tracelink/dnp/sdk/appregister/testCases/dnprx";
        ModuleContext moduleContext = createModuleContext(deployedAt);
        VerticleMessenger messenger = VerticleMessengerBuilder.builder()
                .withModuleContext(moduleContext).build(getClass());
        TLApplicationVerticle verticle = spy(createTLApplicationVerticle(moduleContext, messenger));

        ModuleCollection.addItems(moduleContext,
                new MetricRegistry(moduleContext),
                verticle.getMessenger(),
                verticle.getCircuitBreakerRegistry());

        DnpApplicationVerticleDelegateRx delegateRx = new DnpApplicationVerticleDelegateRx(verticle);
        delegateRx.initialize(moduleContext)
                .test()
                .assertNoErrors();

        when(redisClient.rxGetHashFieldValue(eq("GLOBAL_MESSAGE_FLOW_SERVICES"), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException()));
        delegateRx.registerTransactionWorkflowHandlers(new JsonObject())
                .test()
                .assertNoErrors();
    }

    private ModuleContext createModuleContext(String deployedAt) {
        return ModuleContext.builder()
                .withModuleType("java")
                .withApplicationId(uuid())
                .withDeployedAt(deployedAt)
                .withDeploymentName("testDep")
                .withProvider(GlobalConstants.PROMETHEUS_OWNER_ID)
                .withManifestId(uuid())
                .withModuleName(MODULE_NAME)
                .withBuildName("testBuild")
                .withAppName(APP_NAME)
                .withConfigMap(defaultConfig.getMap())
                .withModuleClassLoader(this.getClass().getClassLoader())
                .build();
    }

    private ModuleContext createJsModuleContext(String deployedAt) {
        return ModuleContext.builder()
                .withModuleType("javascript")
                .withApplicationId(uuid())
                .withDeployedAt(deployedAt)
                .withDeploymentName("testDep")
                .withProvider(GlobalConstants.PROMETHEUS_OWNER_ID)
                .withManifestId(uuid())
                .withModuleName(MODULE_NAME)
                .withBuildName("testBuild")
                .withAppName(APP_NAME)
                .withConfigMap(defaultConfig.getMap())
                .withModuleClassLoader(this.getClass().getClassLoader())
                .build();
    }
}