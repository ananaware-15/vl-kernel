package com.tracelink.dnp.sdk.pubsub;

import com.tracelink.dnp.sdk.context.ModuleContext;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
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
    public void testAddRemove() {
        ModuleContext moduleContext = genModuleContext();
        VerticleMessenger messenger = new VerticleMessenger();

        VerticleMessengerCollection.add(moduleContext, messenger);
        VerticleMessenger msgr = VerticleMessengerCollection.get(moduleContext);
        assertThat(msgr, is(notNullValue()));
        assertThat(msgr, is(messenger));

        VerticleMessengerCollection.remove(moduleContext);
        msgr = VerticleMessengerCollection.get(moduleContext);
        assertThat(msgr, is(nullValue()));
    }

    @Test
    public void testGet() {
        ModuleContext moduleContext = genModuleContext();
        VerticleMessenger messenger = new VerticleMessenger();

        VerticleMessengerCollection.add(moduleContext, messenger);
        VerticleMessenger msgr = VerticleMessengerCollection.get(moduleContext);
        assertThat(msgr, is(notNullValue()));
        assertThat(msgr, is(messenger));

        ModuleContext moduleContext2 = genModuleContext();
        msgr = VerticleMessengerCollection.get(moduleContext2);
        assertThat(msgr, is(nullValue()));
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
