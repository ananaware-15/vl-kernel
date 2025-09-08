package com.tracelink.dnp.kernel;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.configs.DeployConfigUtil;
import com.tracelink.dnp.kernel.deploy.ArtifactDownloader;
import com.tracelink.dnp.kernel.deploy.VerticleDeployer;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv2.Data;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv2.EnvironmentManagerRuntimeDeploymentDefinitionV2;
import com.tracelink.dnp.pojos.kernel.DeploymentConfig;
import com.tracelink.dnp.sdk.TLApplicationVerticle;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;
import io.vertx.config.ConfigChange;
import io.vertx.core.json.JsonObject;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

public class TLKernelVerticleTest {

    private TLKernelVerticle verticle;
    private ContextLogger logger;
    private Semaphore configSemaphore;

    @BeforeAll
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

    @BeforeEach
    public void beforeEach() throws Exception {
        logger = UnitTestUtils.createUnitTestLogger(getClass());
        DeployConfigUtil.setLogger(logger);
        verticle = setupVerticle();
        configSemaphore = (Semaphore) FieldUtils.readField(verticle, "configChangeSemaphore", true);
    }

    @AfterEach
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
        verticle.onConfigChange(configChange);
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
    public void testPropagateKernelConfigChange() {
        MPFMessagePipelineManagerRegistry registry = mock(MPFMessagePipelineManagerRegistry.class);
        MessageRegistries.set(registry, new HashMap<>());

        // Construct a DeploymentConfig object with some kernel configuration changes in it.
        JsonObject config = new JsonObject();
        config.put("deploymentName", getClass().getSimpleName());
        config.put("deploymentTag", uuid());
        config.put("appsYaml", new JsonObject());
        config.getJsonObject("appsYaml").put("apps", new ArrayList<>());
        config.put("kernelYaml", new JsonObject());
        config.getJsonObject("kernelYaml").put("mpfConfigurationSetting", new JsonObject());
        config.getJsonObject("kernelYaml").getJsonObject("mpfConfigurationSetting").put("maxWaitCycles", 10);

        // Remember the kernel config section of the deployment config.
        KernelConfigurationSettingsTypeDefinition kernelConfig = DeployConfigUtil.parseConfig(config).getKernelConfig();

        // Mock the deployment of modules.
        doReturn(Single.just(new ArrayList<>())).when(verticle).deployModules(any(), any());

        // Run the test by simulating a call to onConfigChange.
        ConfigChange configChange = new ConfigChange(null, config);
        verticle.onConfigChange(configChange);
        UnitTestUtils.sleep(300);
        boolean acquire = Try.of(() -> configSemaphore.tryAcquire(10, TimeUnit.SECONDS))
                .orElseThrow(RuntimeException::new);
        assertThat(acquire, is(true));
        configSemaphore.release();

        // Verify that the expected kernel configuration was propagated via KernelConfigMonitor
        assertThat(KernelConfigMonitor.getCurrentConfig(), is(kernelConfig));

        // Verify that the registry was notified the list of module contexts has changed
        Mockito.verify(registry).updateModuleContexts(anyList());
    }

    @Test
    public void testOnConfigChangeEmpty() throws Exception {
        JsonObject config = new JsonObject();

        AtomicBoolean answered = catchHandleConfigChange(config);

        ConfigChange configChange = new ConfigChange(null, null);
        verticle.onConfigChange(configChange);
        assertThat(answered.get(), is(false));
    }

    @Test
    public void testOnConfigChangeIsShutdown() throws Exception {
        JsonObject config = new JsonObject();
        config.put("str", "value");
        config.put("int", 23);

        FieldUtils.writeField(verticle, "isShutdown", new AtomicBoolean(true), true);

        AtomicBoolean answered = catchHandleConfigChange(config);

        ConfigChange configChange = new ConfigChange(null, config);
        verticle.onConfigChange(configChange);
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
        BiConsumer<String, Throwable> appDeployDone = (appName, err) -> {
            System.out.printf("** Deployment of %s complete: %s\n", appName, (err == null ? "success" : "failed"));
            if (appName.equals(failedApp)) {
                assertThat(err, is(notNullValue()));
            } else {
                assertThat(err, is(nullValue()));
            }
            appsDeployed.add(appName);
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
            when(downloader.getArtifactName())
                    .thenReturn(ctx.getArtifactName());
            when(downloader.downloadArtifactFromBucket(any()))
                    .thenReturn(Single.just(Path.of(ctx.getModuleName())));
            return downloader;
        };

        TLKernelVerticle.VerticleDeployerFactory deployerFactory = (vertx, cfg, log, mgr, dd) -> {
            TLApplicationVerticle applicationVerticle = Mockito.mock(TLApplicationVerticle.class);
            dd.withDeployedVerticle(applicationVerticle).withDeploymentId(uuid());

            VerticleDeployer deployer = Mockito.mock(VerticleDeployer.class);
            when(deployer.expandArtifactAndCreateVerticleTemplate())
                    .thenReturn(Single.just(deployer));
            when(deployer.deploy()).thenAnswer(inv ->
                    dd.getArtifactName().contains("fail")
                            ? Single.error(new RuntimeException("Expected deployment failed"))
                            : Single.just(Pair.of(dd, uuid())));
            when(deployer.getLogger()).thenReturn(log);
            when(deployer.getModuleContext()).thenReturn(dd.getModuleContext());
            return deployer;
        };

        TLKernelVerticle kernelVerticle = spy(new TLKernelVerticle(downloaderFactory, deployerFactory));
        kernelVerticle.setupConfigChange();

        FieldUtils.writeField(kernelVerticle, "kernelLogger", logger, true);

        DeploymentConfig deploymentConfig = new DeploymentConfig()
                .withDeploymentName("deployment-name")
                .withDeploymentTag("deployment-tag");
        FieldUtils.writeField(kernelVerticle, "deploymentConfig", deploymentConfig, true);

        return kernelVerticle;
    }

    private AtomicBoolean catchHandleConfigChange(JsonObject expected) throws Exception {
        AtomicBoolean answered = new AtomicBoolean(false);

        doAnswer(inv -> {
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
        }).when(verticle).handleConfigChange(any(ConfigChange.class));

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
