package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.appregister.TLAppScanner;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.circuitbreaker.registry.HandlerCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.ContextPoolConductor;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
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
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.spy;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "javax.net.ssl.*", "org.xml.*", "javax.management.*", "sun.security.ssl.*"})
@PrepareForTest({Schedulers.class, BackendRegistries.class})
public class DnpBaseApplicationVerticleDelegateTest extends ContextTestHelper {

    private static final String MODULE_NAME = "module-qe";
    private static final String APP_NAME = "qe";

    @Test
    public void testCreateStartupHeaders() {
        defaultConfig.put("initialOutboundDataSpace", "default");
        defaultConfig.put("initialOwner", GlobalConstants.PROMETHEUS_OWNER_ID);

        ModuleContext moduleContext = ModuleContext.builder()
                .withModuleClassLoader(this.getClass().getClassLoader())
                .withAppName("testApp")
                .build();
        TLApplicationVerticle parentVerticle = createTLApplicationVerticle(moduleContext);

        DnpBaseApplicationVerticleDelegate delegate = new DnpApplicationVerticleDelegate(parentVerticle);
        HeadersInternalRequestHeaderV2 headers = delegate.createStartupHeaders(moduleContext, defaultConfig);
        assertEquals("testApp", headers.getContext().getAppName());
        assertEquals("", headers.getContext().getAuthzToken());
        assertEquals(GlobalConstants.PROMETHEUS_OWNER_ID, headers.getContext().getOwnerId());
        assertEquals("default", headers.getDataspace());
        assertEquals(delegate.defaultLogger.getLicensePlate(), headers.getLicensePlate());
    }

    @Test
    public void testRegisterHandlersAndAppModulesRx() {
        String deployedAt = "src/test/java/com/tracelink/dnp/sdk/appregister/testCases/dnprx";
        ModuleContext moduleContext = createModuleContext(deployedAt);
        TLApplicationVerticle verticle = createTLApplicationVerticle(moduleContext);
        var metricRegistry = new MetricRegistry(moduleContext);

        ModuleCollection.addItems(moduleContext,
                metricRegistry,
                verticle.getMessenger(),
                new HandlerCircuitBreakerRegistry(moduleContext, metricRegistry, verticle.getMessenger()));

        DnpApplicationVerticleDelegateRx delegateRx = new DnpApplicationVerticleDelegateRx(verticle);
        delegateRx.initialize(moduleContext)
                .test()
                .assertNoErrors();

        TLAppScanner appScanner = new TLAppScanner(moduleContext, contextLogger, null, "");
        appScanner.performScan()
                .flatMapCompletable(results -> delegateRx.registerHandlersAndAppModules(moduleContext, results))
                .doOnComplete(() -> {
                    assertThat(delegateRx.appModuleHolders.size(), is(1));
                    assertThat(delegateRx.eventProcessors.size(), is(7));
                    assertThat(delegateRx.messageProcessors.size(), is(4));
                    assertThat(delegateRx.conditions.size(), is(1));
                    assertThat(delegateRx.transitions.size(), is(1));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testCreateMessageHandlerRegistry() {
        String deployedAt = "src/test/java/com/tracelink/dnp/sdk/appregister/testCases/dnprx";
        ModuleContext moduleContext = createModuleContext(deployedAt);
        TLApplicationVerticle verticle = createTLApplicationVerticle(moduleContext);
        var metricRegistry = new MetricRegistry(moduleContext);

        ModuleCollection.addItems(moduleContext,
                metricRegistry,
                verticle.getMessenger(),
                new HandlerCircuitBreakerRegistry(moduleContext, metricRegistry, verticle.getMessenger()));
        Whitebox.setInternalState(verticle, "messageHandlerRegistry", (TLMessageHandlerRegistry) null);
        DnpApplicationVerticleDelegateRx delegateRx = new DnpApplicationVerticleDelegateRx(verticle);
        delegateRx.initialize(moduleContext)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testFailToStartNoPipelineManagerForApp() {
        MPFMessagePipelineManagerRegistry registry = spy(MPFMessagePipelineManagerRegistry.class);
        doNothing().when(registry).addPipelineManagerForApp(isA(ModuleContext.class), isA(ContextLogger.class),
                isA(io.vertx.reactivex.core.Vertx.class), isNull());
        String deployedAt = "src/test/java/com/tracelink/dnp/sdk/appregister/testCases/dnprx";
        ModuleContext moduleContext = createModuleContext(deployedAt);
        TLApplicationVerticle verticle = createTLApplicationVerticle(moduleContext);
        verticle.setMessageRegistries(registry, new TLMessageHandlerRegistry());
        var metricRegistry = new MetricRegistry(moduleContext);

        ModuleCollection.addItems(moduleContext,
                metricRegistry,
                verticle.getMessenger(),
                new HandlerCircuitBreakerRegistry(moduleContext, metricRegistry, verticle.getMessenger()));
        Whitebox.setInternalState(verticle, "messageHandlerRegistry", (TLMessageHandlerRegistry) null);
        try {
            DnpApplicationVerticleDelegateRx delegateRx = new DnpApplicationVerticleDelegateRx(verticle);
            fail();
        } catch (IllegalStateException e) {
            assertTrue("No TLMessagePipelineManager found for app: qe".equals(e.getMessage()));
        }
    }

    private ModuleContext createModuleContext(String deployedAt) {
        return ModuleContext.builder()
                .withModuleType("java")
                .withApplicationId(uuid())
                .withDeployedAt(deployedAt)
                .withDeploymentName("testDep")
                .withProvider(GlobalConstants.PROMETHEUS_OWNER_ID)
                .withModuleName(MODULE_NAME)
                .withBuildName("testBuild")
                .withAppName(APP_NAME)
                .withConfigMap(defaultConfig.getMap())
                .withModuleClassLoader(this.getClass().getClassLoader())
                .build();
    }

    private TLApplicationVerticle createTLApplicationVerticle(ModuleContext moduleContext) {
        var verticle = new TLApplicationVerticle();
        verticle.init(Vertx.vertx(), Mockito.mock(Context.class));
        verticle.moduleContext = moduleContext;
        verticle.baseLogger = contextLogger;
        verticle.config = new io.vertx.core.json.JsonObject(defaultConfig.getMap());
        verticle.vaultKeyLoader = vaultKeyLoader;
        verticle.setMessageRegistries(new MPFMessagePipelineManagerRegistry(), new TLMessageHandlerRegistry());

        ContextPoolConductor conductor = ContextPoolHelper.createConductor();
        Whitebox.setInternalState(verticle, conductor, TLApplicationVerticle.class);

        PolicyVerifier policyVerifier = PowerMockito.mock(PolicyVerifier.class);
        Whitebox.setInternalState(verticle, policyVerifier, TLApplicationVerticle.class);

        PrefixLookupManagerVertex prefixLookupManager = PowerMockito.mock(PrefixLookupManagerVertex.class);
        Whitebox.setInternalState(verticle, prefixLookupManager, TLBaseVerticle.class);

        return verticle;
    }
}