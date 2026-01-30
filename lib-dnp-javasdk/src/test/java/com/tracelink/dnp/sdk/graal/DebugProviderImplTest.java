package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.systemdebug.js.remotedebug.RemoteDebugController;
import com.tracelink.dnp.systemdebug.js.remotedebug.RemoteDebugProvider;
import com.tracelink.dnp.testutils.UnitTestUtils;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Optional;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({RemoteDebugRegistry.class})
public class DebugProviderImplTest {

    private DnpContextRxImpl context;
    private ContextLogger logger;

    @Before
    public void beforeEach() {
        logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));

        ModuleContext moduleContext = ModuleContext.builder()
                .withAppName(getClass().getName())
                .withModuleName(getClass().getSimpleName())
                .withManifestId(uuid())
                .build();

        context = Mockito.mock(DnpContextRxImpl.class);
        Mockito.when(context.getModuleContext()).thenReturn(moduleContext);
        Mockito.when(context.log()).thenReturn(logger);
    }

    @Test
    public void testGetControllerSuccess() {
        RemoteDebugController controller = Mockito.mock(RemoteDebugController.class);
        setupRegistryMock(controller);

        RemoteDebugProvider provider = new DebugProviderImpl();
        Optional<RemoteDebugController> ctrl = provider.getController(context, "testGetControllerSuccess");
        assertTrue(ctrl.isPresent());
        assertThat(ctrl.get(), is(controller));
    }

    @Test
    public void testGetControllerNotFound() {
        setupRegistryMock(null);

        RemoteDebugProvider provider = new DebugProviderImpl();
        Optional<RemoteDebugController> ctrl = provider.getController(context, "testGetControllerNotFound");
        assertFalse(ctrl.isPresent());
    }

    @Test
    public void testGetControllerException() {
        PowerMockito.mockStatic(RemoteDebugRegistry.class);
        PowerMockito.when(RemoteDebugRegistry.getController(anyString(), anyString(), any()))
                .thenThrow(new RuntimeException("Expected"));

        RemoteDebugProvider provider = new DebugProviderImpl();
        Optional<RemoteDebugController> ctrl = provider.getController(context, "testGetControllerException");
        assertFalse(ctrl.isPresent());

        ArgumentCaptor<String> errorMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger).error(errorMsg.capture(), any(Throwable.class));
        assertThat(errorMsg.getValue(), containsString("Failed to get controller"));
    }

    private void setupRegistryMock(RemoteDebugController controller) {
        PowerMockito.mockStatic(RemoteDebugRegistry.class);
        PowerMockito.when(RemoteDebugRegistry.getController(anyString(), anyString(), any()))
                .thenReturn(Optional.ofNullable(controller));
    }
}
