package com.tracelink.dnp.kernel;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.configs.DeployConfigUtil;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv2.Data;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv2.EnvironmentManagerRuntimeDeploymentDefinitionV2;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.utils.TitleBanner;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.config.ConfigChange;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.powermock.api.mockito.PowerMockito.doNothing;
import static org.powermock.api.mockito.PowerMockito.doReturn;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PrepareForTest({TLKernelVerticle.class, KernelConfigMonitor.class, DeployConfigUtil.class, MessageRegistries.class,
        TitleBanner.class})
public class TLKernelVerticleTest {

    @Test
    public void testOnConfigChangeSuccess() throws Exception {
        TLKernelVerticle verticle = setupVerticle();

        JsonObject config = new JsonObject();
        config.put("str", "value");
        config.put("int", 23);

        AtomicBoolean answered = catchHandleConfigChange(verticle, config);

        ConfigChange configChange = new ConfigChange(null, config);
        Try<Void> whitebox = Try.run(() ->
                Whitebox.invokeMethod(verticle, "onConfigChange", configChange));
        assertThat(whitebox.isSuccess(), is(true));
        assertThat(answered.get(), is(true));
    }

    /**
     * See https://tracelink.jira.com/browse/CMCP-34370
     * This test validates that KernelConfigMonitor is properly notified if there are any config changes in the
     * overall deployment.
     */
    @Test
    public void testPropagateKernelConfigChange() throws Exception {
        TLKernelVerticle verticle = setupVerticle();

        // Spy on DeployConfigUtil.  Skip validation of DeploymentConfig object.  Allow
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
        doReturn(Single.just(new ArrayList())).when(verticle, "deployModules", any());

        // Mock KernelConfigMonitor but remember any values passed to notify(KernelConfigurationSettingsTypeDefinition)
        mockStatic(KernelConfigMonitor.class);
        ArgumentCaptor<KernelConfigurationSettingsTypeDefinition> kernelConfigCaptor = ArgumentCaptor.forClass(KernelConfigurationSettingsTypeDefinition.class);
        doNothing().when(KernelConfigMonitor.class, "notify", kernelConfigCaptor.capture());

        // Mock some logging.
        mockStatic(TitleBanner.class);

        // Run the test by simulating a call to onConfigChange.
        ConfigChange configChange = new ConfigChange(null, config);
        Try<Void> whitebox = Try.run(() ->
                Whitebox.invokeMethod(verticle, "onConfigChange", configChange));
        assertTrue(whitebox.isSuccess());

        // Verify that the expected kernel configuration was propagated via KernelConfigMonitor
        verifyStatic(KernelConfigMonitor.class, times(1));
        KernelConfigMonitor.notify(any(KernelConfigurationSettingsTypeDefinition.class));
        assertEquals(kernelConfig, kernelConfigCaptor.getValue());
    }

    @Test
    public void testOnConfigChangeEmpty() throws Exception {
        TLKernelVerticle verticle = setupVerticle();

        JsonObject config = new JsonObject();

        AtomicBoolean answered = catchHandleConfigChange(verticle, config);

        ConfigChange configChange = new ConfigChange(null, null);
        Try<Void> whitebox = Try.run(() ->
                Whitebox.invokeMethod(verticle, "onConfigChange", configChange));
        assertThat(whitebox.isSuccess(), is(true));
        assertThat(answered.get(), is(false));
    }

    @Test
    public void testOnConfigChangeIsShutdown() throws Exception {
        TLKernelVerticle verticle = setupVerticle();

        JsonObject config = new JsonObject();
        config.put("str", "value");
        config.put("int", 23);

        Whitebox.setInternalState(verticle, "isShutdown", new AtomicBoolean(true));

        AtomicBoolean answered = catchHandleConfigChange(verticle, config);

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

        var applications = runtimeDeploymentDefinition.getData()
                .getApplications();
    }

    private TLKernelVerticle setupVerticle() throws Exception {
        TLKernelVerticle verticle = spy(new TLKernelVerticle());

        Try<Void> whitebox = Try.run(() ->
                Whitebox.invokeMethod(verticle, "setupConfigChange"));
        assertThat(whitebox.isSuccess(), is(true));

        Field field = PowerMockito.field(TLKernelVerticle.class, "kernelLogger");
        field.set(TLKernelVerticle.class, mock(ContextLogger.class));

        return verticle;
    }

    private AtomicBoolean catchHandleConfigChange(TLKernelVerticle verticle, JsonObject expected) throws Exception {
        AtomicBoolean answered = new AtomicBoolean(false);

        PowerMockito.doAnswer(inv -> {
            ConfigChange cfg = inv.getArgument(0);
            assertThat(cfg, is(notNullValue()));

            JsonObject newConfiguration = cfg.getNewConfiguration();
            assertThat(newConfiguration, is(notNullValue()));
            assertThat(newConfiguration.getString("str"), is(expected.getString("str")));
            assertThat(newConfiguration.getInteger("int"), is(expected.getInteger("int")));
            answered.set(true);

            return Single.just(Collections.emptyList());
        }).when(verticle, "handleConfigChange", any(ConfigChange.class));

        return answered;
    }
}
