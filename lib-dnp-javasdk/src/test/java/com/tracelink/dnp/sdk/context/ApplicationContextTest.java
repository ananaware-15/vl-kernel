package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.List;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

public class ApplicationContextTest {

    @Test
    public void testConstruct() {
        ModuleContext moduleContext = genModuleContext();
        ApplicationContext applicationContext = new ApplicationContext(moduleContext);
        assertThat(applicationContext.getApplicationId(), is(moduleContext.getApplicationId()));
        assertThat(applicationContext.getApplicationName(), is(moduleContext.getApplicationName()));
        assertThat(applicationContext.getHealthCheckMonitor(), is(notNullValue()));
        assertThat(applicationContext.getStartupMonitor(), is(notNullValue()));
    }

    @Test
    public void testAddRemoveModule() {
        ModuleContext moduleContext = genModuleContext();
        ApplicationContext applicationContext = new ApplicationContext(moduleContext);
        VerticleMessenger verticleMessenger = Mockito.mock(VerticleMessenger.class);

        applicationContext.addModule(moduleContext, verticleMessenger);
        List<ModuleContext> modules = applicationContext.getModules();
        assertThat(modules.size(), is(1));

        applicationContext.removeModule(moduleContext);
        modules = applicationContext.getModules();
        assertThat(modules.size(), is(0));
    }

    private ModuleContext genModuleContext() {
        return ModuleContext.builder()
                .withApplicationId(uuid())
                .withAppName(getClass().getSimpleName())
                .build();
    }
}
