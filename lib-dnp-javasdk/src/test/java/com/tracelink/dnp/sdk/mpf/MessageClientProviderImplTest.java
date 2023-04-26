package com.tracelink.dnp.sdk.mpf;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.mpf.MessageClientProvider;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.smclient.rx.VaultKeyLoaderFactory;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.ModuleCollection;

import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;

import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;
import java.util.Optional;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_APP_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_MODULE_NAME;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({VaultKeyLoaderFactory.class})
public class MessageClientProviderImplTest extends ContextTestHelper {

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + MessageClientProviderImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);
        System.setProperty("local", "true");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + MessageClientProviderImplTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        Map<String, Object> moduleConfigMap = Map.of(
                "initialOwner", GlobalConstants.PROMETHEUS_OWNER_ID,
                "initialOutboundDataSpace", GlobalConstants.STARTUP_DATASPACE,
                GlobalConstants.DISABLE_SOLUTION_ID_LOOKUP_KEY, true);

        this.vertx = VertxUtils.getInstance().getVertx().orElseGet(Vertx::vertx);
        this.moduleContext = ModuleContext.builder()
                .withConfigMap(moduleConfigMap)
                .withModuleClassLoader(this.getClass().getClassLoader())
                .withKernelConfiguration(KernelConfigMonitor.getCurrentConfig())
                .withAppName(DNP_RUNTIME_APP_NAME)
                .withModuleName(String.join(".", DNP_RUNTIME_APP_NAME, DNP_RUNTIME_MODULE_NAME))
                .build();
        var verticleMessenger = new VerticleMessenger();
        var metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext,
                verticleMessenger,
                metricRegistry);
        VaultKeyLoader loader = TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER;
        PowerMockito.mockStatic(VaultKeyLoaderFactory.class);
        PowerMockito.when(VaultKeyLoaderFactory.getVaultKeyLoader()).thenReturn(Optional.of(loader));
        mockFeatureToggleClient();
    }

    @Test
    public void testGetClient() {
        MessageClientProvider provider = new MessageClientProviderImpl();
        provider.getClient()
                .doOnSuccess(client -> assertThat(client, is(notNullValue())))
                .test()
                .assertNoErrors();
    }
}
