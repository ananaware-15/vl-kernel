package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.systemdebug.js.hotreload.HotReloadController;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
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
public class HotReloadRegistryTest {

    private static final VerticleMessenger MESSENGER = new VerticleMessenger();

    @After
    public void afterEach() {
        HotReloadRegistry.clear();
    }

    @Test
    public void testRegisterUnregister() {
        ModuleContext context = genModuleContext();

        // Register
        HotReloadControllerImpl controller = HotReloadControllerImpl.builder()
                .withContext(PowerMockito.mock(DnpContextJs.class))
                .withJsEntities(new JsEntitySet())
                .withMessenger(MESSENGER)
                .withRootDirectory(".")
                .withPoolSupplier((str) -> null)
                .build()
                .get();
        HotReloadRegistry.registerController(context, controller);

        // Get with context, should find it
        Optional<HotReloadController> ctrlOpt = HotReloadRegistry.getController(
                context.getModuleName(),
                context.getManifestId(),
                context.getAppversionId());
        assertThat(ctrlOpt.isPresent(), is(true));

        // Get with different manifest ID, shouldn't find it
        ctrlOpt = HotReloadRegistry.getController(
                context.getModuleName(),
                uuid(),
                context.getAppversionId());
        assertThat(ctrlOpt.isPresent(), is(false));

        // Remove
        HotReloadRegistry.unregisterController(context);

        // Should no longer find it
        ctrlOpt = HotReloadRegistry.getController(
                context.getModuleName(),
                context.getManifestId(),
                context.getAppversionId());
        assertThat(ctrlOpt.isPresent(), is(false));
    }

    private ModuleContext genModuleContext() {
        return ModuleContext.builder()
                .withModuleName(getClass().getSimpleName())
                .withManifestId(uuid())
                .build();
    }
}
