package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.systemdebug.js.remotedebug.RemoteDebugController;
import com.tracelink.dnp.testutils.UnitTestUtils;
import org.junit.After;
import org.junit.Test;
import org.mockito.Mockito;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

public class RemoteDebugRegistryTest {

    @After
    public void afterEach() {
        RemoteDebugRegistry.clear();
    }

    @Test
    public void testRegisterUnregister() {
        RemoteDebugController controller = Mockito.mock(RemoteDebugController.class);
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        ModuleContext context = ModuleContext.builder()
                .withModuleName(getClass().getSimpleName())
                .withManifestId(uuid())
                .build();

        RemoteDebugRegistry.registerController(context, controller, logger);

        // Get with context, controller should be found
        var ctrlOpt = RemoteDebugRegistry.getController(
                context.getModuleName(),
                context.getManifestId(),
                logger);
        assertThat(ctrlOpt.isPresent(), is(true));
        assertThat(ctrlOpt.get(), is(controller));

        // Get with a different manifest ID, should not be found
        ctrlOpt = RemoteDebugRegistry.getController(
                context.getModuleName(),
                uuid(),
                logger);
        assertThat(ctrlOpt.isPresent(), is(false));

        // Remove
        RemoteDebugRegistry.unregisterController(context, logger);

        // Should no longer find controller
        ctrlOpt = RemoteDebugRegistry.getController(
                context.getModuleName(),
                context.getManifestId(),
                logger);
        assertThat(ctrlOpt.isPresent(), is(false));
    }
}
