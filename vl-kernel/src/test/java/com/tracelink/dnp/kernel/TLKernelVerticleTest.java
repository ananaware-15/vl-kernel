package com.tracelink.dnp.kernel;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.configs.DeployConfigUtil;
import com.tracelink.dnp.kernel.deploy.ArtifactDownloader;
import com.tracelink.dnp.kernel.deploy.VerticleDeployer;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv2.Data;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv2.EnvironmentManagerRuntimeDeploymentDefinitionV2;
import com.tracelink.dnp.pojos.kernel.DeploymentConfig;
import com.tracelink.dnp.sdk.TLApplicationVerticle;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.utils.TitleBanner;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.config.ConfigChange;
import io.vertx.core.json.JsonObject;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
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

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.CoreMatchers.either;
import static org.hamcrest.CoreMatchers.endsWith;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.CoreMatchers.startsWith;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.powermock.api.mockito.PowerMockito.doReturn;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({TLKernelVerticle.class, KernelConfigMonitor.class, DeployConfigUtil.class, MessageRegistries.class,
        TitleBanner.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TLKernelVerticleTest {

    private TLKernelVerticle verticle;
    private ContextLogger logger;
    private Semaphore configSemaphore;

    @BeforeClass
    public static void beforeAll() {
        // Setup Micrometer metrics
        VertxPrometheusOptions vertxPrometheusOptions = new VertxPrometheusOptions().setEnabled(true);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions()
                .setPrometheusOptions(vertxPrometheusOptions)
                .setJvmMetricsEnabled(true)
                .setEnabled(true)
                .setFactory(new VertxMetricsFactoryImpl());

        BackendRegistries.setupBackend(options);
    }

    @Before
    public void beforeEach() throws Exception {
        logger = UnitTestUtils.createUnitTestLogger(getClass());
        verticle = setupVerticle();
        configSemaphore = Whitebox.getInternalState(verticle, Semaphore.class);
    }

    @After
    public void afterEach() {
        BackendRegistries.getDefaultNow().clear();
    }

    @Test
    public void testOnConfigChangeSuccess() throws Exception {
        JsonObject config = new JsonObject();
        config.put("str", "value");
        config.put("int", 23);

        AtomicBoolean answered = catchHandleConfigChange(config);

        ConfigChange configChange = new ConfigChange(null, config);
        Try<Void> whitebox = Try.run(() ->
                Whitebox.invokeMethod(verticle, "onConfigChange", configChange));
        assertThat(whitebox.isSuccess(), is(true));
        UnitTestUtils.sleep(500);
        boolean acquire = configSemaphore.tryAcquire(10, TimeUnit.SECONDS);
        assertThat(acquire, is(true));
        configSemaphore.release();
        assertThat(answered.get(), is(true));
    }

    /**
     * See <a href="https://tracelink.jira.com/browse/CMCP-34370"/>
     * This test validates that KernelConfigMonitor is properly notified if there are any config changes in the
     * overall deployment.
     */
    @Test
    public void testPropagateKernelConfigChange() throws Exception {
        // Spy on DeployConfigUtil.  Skip validation of DeploymentConfig object.
        spy(DeployConfigUtil.class);
        doReturn(true).when(DeployConfigUtil.class, "deploymentConfigCheckNull", any());

        // Mock message registries.
        mockStatic(MessageRegistries.class);
        MPFMessagePipelineManagerRegistry registry = mock(MPFMessagePipelineManagerRegistry.class);
        when(MessageRegistries.get()).thenReturn(Pair.of(registry, new HashMap<>()));

        // Construct a DeploymentConfig object with some kernel configuration changes in it.
        JsonObject config = new JsonObject();
        config.put("kernelYaml", new JsonObject());
        config.getJsonObject("kernelYaml").put("mpfConfigurationSetting", new JsonObject());
        config.getJsonObject("kernelYaml").getJsonObject("mpfConfigurationSetting").put("maxWaitCycles", 10);

        // Remember the kernel config section of the deployment config.
        KernelConfigurationSettingsTypeDefinition kernelConfig = DeployConfigUtil.parseConfig(config).getKernelConfig();

        // Mock the deployment of modules.
        doReturn(Single.just(new ArrayList<>())).when(verticle, "deployModules", any(), any());

        // Mock KernelConfigMonitor but remember any values passed to notify(KernelConfigurationSettingsTypeDefinition)
        mockStatic(KernelConfigMonitor.class);

        // Mock some logging done inside DeployConfigUtil::processKernelConfig().
        mockStatic(TitleBanner.class);

        // Run the test by simulating a call to onConfigChange.
        ConfigChange configChange = new ConfigChange(null, config);
        Try<Void> whitebox = Try.run(() ->
                Whitebox.invokeMethod(verticle, "onConfigChange", configChange));
        assertTrue(whitebox.isSuccess());
        UnitTestUtils.sleep(300);
        boolean acquire = configSemaphore.tryAcquire(10, TimeUnit.SECONDS);
        assertThat(acquire, is(true));
        configSemaphore.release();

        // Verify that the expected kernel configuration was propagated via KernelConfigMonitor
        verifyStatic(KernelConfigMonitor.class, times(1));
        KernelConfigMonitor.notify(eq(kernelConfig));

        // Verify that the registry was notified the list of module contexts has changed
        Mockito.verify(registry).updateModuleContexts(anyList());
    }

    @Test
    public void testOnConfigChangeEmpty() throws Exception {
        JsonObject config = new JsonObject();

        AtomicBoolean answered = catchHandleConfigChange(config);

        ConfigChange configChange = new ConfigChange(null, null);
        Try<Void> whitebox = Try.run(() ->
                Whitebox.invokeMethod(verticle, "onConfigChange", configChange));
        assertThat(whitebox.isSuccess(), is(true));
        assertThat(answered.get(), is(false));
    }

    @Test
    public void testOnConfigChangeIsShutdown() throws Exception {
        JsonObject config = new JsonObject();
        config.put("str", "value");
        config.put("int", 23);

        Whitebox.setInternalState(verticle, "isShutdown", new AtomicBoolean(true));

        AtomicBoolean answered = catchHandleConfigChange(config);

        ConfigChange configChange = new ConfigChange(null, config);
        Try<Void> whitebox = Try.run(() ->
                Whitebox.invokeMethod(verticle, "onConfigChange", configChange));
        assertThat(whitebox.isSuccess(), is(true));
        assertThat(answered.get(), is(false));
    }

    /**
     * Simple test to make sure that the resolution for TLNK-59214 works
     */
    @Test
    public void testNewDataBuildRuntimeDeploymentMessage() {
        EnvironmentManagerRuntimeDeploymentDefinitionV2 runtimeDeploymentDefinition =
                new EnvironmentManagerRuntimeDeploymentDefinitionV2()
                        .withData(new Data()
                                .withDeploymentName("test")
                                .withDeploymentTag("test"));

        var applications = runtimeDeploymentDefinition.getData().getApplications();
        assertThat(applications, is(notNullValue()));
    }

    @Test
    public void testDeployModules() {
        String critPrioApp = "critical-app";
        String hiPrioApp = "hi-prio-app";
        String lowPrioApp = "low-prio-app";
        final String failedApp = hiPrioApp;
        List<ModuleContext> modules = Lists.newArrayList(
                generateModuleContext("low", lowPrioApp, "0"),
                generateModuleContext("high", hiPrioApp, "fail"),
                generateModuleContext("low", lowPrioApp, "2"),
                generateModuleContext("critical", critPrioApp, "3"));

        List<String> appsDeployed = Lists.newArrayList();
        BiFunction<String, Throwable, Completable> appDeployDone = (appName, err) -> {
            System.out.printf("** Deployment of %s complete: %s\n", appName, (err == null ? "success" : "failed"));
            if (appName.equals(failedApp)) {
                assertThat(err, is(notNullValue()));
            } else {
                assertThat(err, is(nullValue()));
            }
            appsDeployed.add(appName);
            return Completable.complete();
        };
        verticle.deployModules(modules, appDeployDone)
                .map(dds -> {
                    assertThat(dds.size(), is(modules.size() - 1)); // -1 because hiPrioApp failed
                    assertThat(dds.get(0).getModuleContext().getModuleName(), is("module-critical-3"));
                    assertThat(dds.get(1).getModuleContext().getModuleName(), either(is("module-low-0")).or(is("module-low-2")));
                    assertThat(dds.get(2).getModuleContext().getModuleName(), either(is("module-low-0")).or(is("module-low-2")));
                    return dds;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        assertThat(appsDeployed.size(), is(3));
        assertThat(appsDeployed.get(0), is(critPrioApp));
        assertThat(appsDeployed.get(1), is(hiPrioApp));
        assertThat(appsDeployed.get(2), is(lowPrioApp));

        AtomicInteger appMetrics = new AtomicInteger();
        AtomicInteger moduleMetrics = new AtomicInteger();
        BackendRegistries.getDefaultNow().getMeters().forEach(meter -> {
            Timer timer = (Timer) meter;
            assertThat(timer.getId().getTags().size(), is(3));
            String name = meter.getId().getName();
            assertThat(name, startsWith("opus.runtime.kernel"));
            System.out.println("* Metric: " + name + ", count: " + timer.count());
            if (name.contains(".module")) {
                moduleMetrics.incrementAndGet();
            } else {
                appMetrics.incrementAndGet();
            }

            assertThat(timer.count(), is(1L));
            if (name.contains(failedApp)) {
                assertThat(name, endsWith(".failure"));
            } else {
                assertThat(name, endsWith(".success"));
            }
        });

        assertThat(appMetrics.get(), is(3));
        assertThat(moduleMetrics.get(), is(4));
    }

    private TLKernelVerticle setupVerticle() throws Exception {
        TLKernelVerticle.ArtifactDownloaderFactory downloaderFactory = (bucket, log, ctx) -> {
            ArtifactDownloader downloader = Mockito.mock(ArtifactDownloader.class);
            Mockito.when(downloader.getArtifactName())
                    .thenReturn(ctx.getArtifactName());
            Mockito.when(downloader.downloadArtifactFromBucket(any()))
                    .thenReturn(Single.just(Path.of(ctx.getModuleName())));
            return downloader;
        };

        TLKernelVerticle.VerticleDeployerFactory deployerFactory = (vertx, cfg, log, mgr, dd) -> {
            TLApplicationVerticle applicationVerticle = Mockito.mock(TLApplicationVerticle.class);
            dd.withDeployedVerticle(applicationVerticle).withDeploymentId(uuid());

            VerticleDeployer deployer = Mockito.mock(VerticleDeployer.class);
            Mockito.when(deployer.expandArtifactAndCreateVerticleTemplate())
                    .thenReturn(Single.just(deployer));
            Mockito.when(deployer.deploy()).thenAnswer(inv ->
                    dd.getArtifactName().contains("fail")
                            ? Single.error(new RuntimeException("Expected deployment failed"))
                            : Single.just(Pair.of(dd, uuid())));
            Mockito.when(deployer.getLogger()).thenReturn(log);
            Mockito.when(deployer.getModuleContext()).thenReturn(dd.getModuleContext());
            return deployer;
        };

        TLKernelVerticle kernelVerticle = spy(new TLKernelVerticle(downloaderFactory, deployerFactory));
        Try<Void> whitebox = Try.run(() ->
                Whitebox.invokeMethod(kernelVerticle, "setupConfigChange"));
        assertThat(whitebox.isSuccess(), is(true));

        Field field = PowerMockito.field(TLKernelVerticle.class, "kernelLogger");
        field.set(TLKernelVerticle.class, logger);

        DeploymentConfig deploymentConfig = new DeploymentConfig()
                .withDeploymentName("deployment-name")
                .withDeploymentTag("deployment-tag");
        field = PowerMockito.field(TLKernelVerticle.class, "deploymentConfig");
        field.set(TLKernelVerticle.class, deploymentConfig);

        return kernelVerticle;
    }

    private AtomicBoolean catchHandleConfigChange(JsonObject expected) throws Exception {
        AtomicBoolean answered = new AtomicBoolean(false);

        PowerMockito.doAnswer(inv -> {
            ConfigChange cfg = inv.getArgument(0);
            assertThat(cfg, is(notNullValue()));
            logger.debug("catchHandleConfigChange: " + cfg.toJson().toString());

            JsonObject newConfiguration = cfg.getNewConfiguration();
            assertThat(newConfiguration, is(notNullValue()));
            assertThat(newConfiguration.getString("str"), is(expected.getString("str")));
            assertThat(newConfiguration.getInteger("int"), is(expected.getInteger("int")));
            answered.set(true);
            configSemaphore.release();

            return Single.just(Collections.emptyList());
        }).when(verticle, "handleConfigChange", any(ConfigChange.class));

        return answered;
    }

    private ModuleContext generateModuleContext(String startupPriority, String appName, String suffix) {
        return ModuleContext.builder()
                .withApplicationStartupPriority(startupPriority)
                .withDeploymentName("test")
                .withProvider("test")
                .withAppName(appName)
                .withModuleName("module-" + startupPriority + "-" + suffix)
                .withModuleType(ModuleType.JAVA.name())
                .withJar("file-" + startupPriority + "-" + suffix)
                .build();
    }
}
