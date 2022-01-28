package com.tracelink.dnp.sdk;

import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.appregister.TLAppScanner;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.ContextPoolConductor;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.LoggerFactory;
import com.tracelink.dnp.utils.parser.JsonObject;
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

import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "javax.net.ssl.*", "org.xml.*", "javax.management.*", "sun.security.ssl.*"})
@PrepareForTest({Schedulers.class, BackendRegistries.class})
public class DnpBaseApplicationVerticleDelegateTest extends ContextTestHelper {

    private static final String MODULE_NAME = "module-qe";
    private static final String APP_NAME = "qe";

    @Test
    public void testCreateStartupHeaders() {
        ModuleContext mc = Mockito.mock(ModuleContext.class);
        Mockito.when(mc.getAppName()).thenReturn("testApp");

        JsonObject config = JsonObject.of(
                Map.of("initialOutboundDataSpace", "default",
                        "initialOwner", GlobalConstants.PROMETHEUS_OWNER_ID));

        TLApplicationVerticle parentVerticle = new TLApplicationVerticle();
        parentVerticle.init(Vertx.vertx(), Mockito.mock(Context.class));
        parentVerticle.baseLogger = LoggerFactory.createStartUpLogger(TLApplicationVerticle.class, mc);
        parentVerticle.setMessageRegistries(new MPFMessagePipelineManagerRegistry(), new TLMessageHandlerRegistry());
        parentVerticle.moduleContext = ModuleContext.builder().withModuleClassLoader(this.getClass().getClassLoader()).build();
        DnpBaseApplicationVerticleDelegate delegate = new DnpApplicationVerticleDelegate(parentVerticle);
        HeadersInternalRequestHeaderV2 headers = delegate.createStartupHeaders(mc, config);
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

        DnpApplicationVerticleDelegateRx delegateRx = new DnpApplicationVerticleDelegateRx(verticle);
        delegateRx.initialize(moduleContext)
                .test()
                .assertNoErrors();

        TLAppScanner appScanner = new TLAppScanner(moduleContext, contextLogger, null, "");
        appScanner.performScan()
                .flatMapCompletable(results -> delegateRx.registerHandlersAndAppModules(moduleContext, results))
                .doOnComplete(() -> {
                    assertThat(delegateRx.appModuleHolders.size(), is(1));
                    assertThat(delegateRx.eventProcessors.size(), is(5));
                    assertThat(delegateRx.messageProcessors.size(), is(3));
                    assertThat(delegateRx.conditions.size(), is(1));
                    assertThat(delegateRx.transitions.size(), is(1));
                })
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
                .withModuleName(MODULE_NAME)
                .withBuildName("testBuild")
                .withAppName(APP_NAME)
                .withConfigMap(defaultConfig.getMap())
                .withModuleClassLoader(this.getClass().getClassLoader())
                .build();
    }

    private TLApplicationVerticle createTLApplicationVerticle(ModuleContext moduleContext) {
        var verticle = new TLApplicationVerticle();
        verticle.init(coreVertx, Mockito.mock(Context.class));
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