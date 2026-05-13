package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.custompersister.CustomPersister;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.extensible.CustomPersisterRegistry;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import io.vertx.reactivex.core.Vertx;
import org.junit.Test;
import org.mockito.Mockito;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

/**
 * Unit tests covering extensible client builder behavior for custom persister
 * registry-backed clients.
 */
public class ExtensibleClientRxBuilderTest {

    /**
     * Covers the use case where the extensible client builder should create a
     * typed client when the module-scoped registry is already initialized.
     */
    @Test
    public void shouldBuildExtensibleClientWhenRegistryExists() {
        ModuleContext moduleContext = Mockito.mock(ModuleContext.class);
        DnpContextRx context = Mockito.mock(DnpContextRx.class);
        ContextLogger logger = Mockito.mock(ContextLogger.class);

        Mockito.when(context.log()).thenReturn(logger);
        Mockito.when(moduleContext.getModuleName()).thenReturn("mod1");
        Mockito.when(moduleContext.moduleHash()).thenReturn(12345);

        CustomPersisterRegistry registry = new CustomPersisterRegistry(logger);
        registry.register("LSC_SOM", Mockito.mock(CustomPersister.class));
        ModuleCollection.addItems(moduleContext, registry);
        try {
            ExtensibleClientRxImpl client = (ExtensibleClientRxImpl) new ExtensibleClientRxBuilder()
                    .withDnpContextRx(context)
                    .withModuleContext(moduleContext)
                    .withContextLogger(logger)
                    .withVertx(Mockito.mock(Vertx.class))
                    .withType("LSC_SOM")
                    .build();

            assertThat(client, instanceOf(ExtensibleClientRxImpl.class));
            assertThat(client.getType(), is("LSC_SOM"));
        } finally {
            ModuleCollection.removeAll(moduleContext);
        }
    }

    /**
     * Covers the use case where the extensible client builder should fail when
     * no custom persister is registered for the requested type.
     */
    @Test
    public void shouldFailWhenCustomPersisterIsNotRegistered() {
        ModuleContext moduleContext = Mockito.mock(ModuleContext.class);
        DnpContextRx context = Mockito.mock(DnpContextRx.class);
        ContextLogger logger = Mockito.mock(ContextLogger.class);

        Mockito.when(context.log()).thenReturn(logger);
        Mockito.when(moduleContext.getModuleName()).thenReturn("mod1");
        Mockito.when(moduleContext.moduleHash()).thenReturn(12345);

        ModuleCollection.addItems(moduleContext, new CustomPersisterRegistry(logger));
        try {
            try {
                new ExtensibleClientRxBuilder()
                        .withDnpContextRx(context)
                        .withModuleContext(moduleContext)
                        .withContextLogger(logger)
                        .withVertx(Mockito.mock(Vertx.class))
                        .withType("LSC_SOM")
                        .build();
            } catch (IllegalArgumentException ex) {
                assertThat(ex.getMessage(), is("No custom persister registered for type: LSC_SOM"));
                return;
            }
        } finally {
            ModuleCollection.removeAll(moduleContext);
        }

        throw new AssertionError("Expected build to fail when no custom persister is registered");
    }
}
