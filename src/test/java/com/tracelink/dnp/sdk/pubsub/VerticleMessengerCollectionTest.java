package com.tracelink.dnp.sdk.pubsub;

import com.tracelink.dnp.sdk.context.ModuleContext;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Optional;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class VerticleMessengerCollectionTest {

    @After
    public void afterEach() {
        VerticleMessengerCollection.clear();
    }

    @Test
    public void testRegisterUnregister() {
        ModuleContext moduleContext = genModuleContext();
        VerticleMessenger messenger = new VerticleMessenger();

        VerticleMessengerCollection.add(moduleContext, messenger);
        Optional<VerticleMessenger> msgOpt = VerticleMessengerCollection.get(moduleContext);
        assertThat(msgOpt.isPresent(), is(true));
        assertThat(msgOpt.get(), is(messenger));

        VerticleMessengerCollection.remove(moduleContext);
        msgOpt = VerticleMessengerCollection.get(moduleContext);
        assertThat(msgOpt.isPresent(), is(false));
    }

    @Test
    public void testFind() {
        ModuleContext moduleContext = genModuleContext();
        VerticleMessenger messenger = new VerticleMessenger();

        VerticleMessengerCollection.add(moduleContext, messenger);
        Optional<VerticleMessenger> msgOpt = VerticleMessengerCollection.get(moduleContext);
        assertThat(msgOpt.isPresent(), is(true));
        assertThat(msgOpt.get(), is(messenger));

        ModuleContext moduleContext2 = genModuleContext();
        msgOpt = VerticleMessengerCollection.get(moduleContext2);
        assertThat(msgOpt.isPresent(), is(false));
    }

    private ModuleContext genModuleContext() {
        return ModuleContext.builder()
                .withModuleName(getClass().getSimpleName())
                .withModuleType("java")
                .withAppName(getClass().getName())
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .build();
    }
}
