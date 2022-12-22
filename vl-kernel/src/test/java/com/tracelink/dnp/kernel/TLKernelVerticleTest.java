package com.tracelink.dnp.kernel;

import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv1.Data;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv1.EnvironmentManagerRuntimeDeploymentDefinitionV1;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.config.ConfigChange;
import io.vertx.core.json.JsonObject;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;

@RunWith(PowerMockRunner.class)
@PrepareForTest({TLKernelVerticle.class})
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
        EnvironmentManagerRuntimeDeploymentDefinitionV1 runtimeDeploymentDefinition =
                new EnvironmentManagerRuntimeDeploymentDefinitionV1()
                        .withData(new Data()
                                .withDeploymentName("test")
                                .withDeploymentTag("test"));

        var applications = runtimeDeploymentDefinition.getData()
                .getApplications();
    }

    private TLKernelVerticle setupVerticle() {
        TLKernelVerticle verticle = PowerMockito.spy(new TLKernelVerticle());

        Try<Void> whitebox = Try.run(() ->
                Whitebox.invokeMethod(verticle, "setupConfigChange"));
        assertThat(whitebox.isSuccess(), is(true));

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
