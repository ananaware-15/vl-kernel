package com.tracelink.dnp.sdk.context.worldview.extensible;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.custompersister.CustomPersister;
import org.junit.Test;
import org.mockito.Mockito;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

public class CustomPersisterRegistryTest {

    /**
     * Covers the duplicate registration use case to ensure a custom persister
     * type is only registered once per module.
     */
    @Test
    public void shouldRejectDuplicateTypeRegistration() {
        CustomPersisterRegistry registry = new CustomPersisterRegistry(Mockito.mock(ContextLogger.class));
        CustomPersister first = Mockito.mock(CustomPersister.class);
        CustomPersister second = Mockito.mock(CustomPersister.class);

        registry.register("LSC_SOM", first);
        try {
            registry.register("LSC_SOM", second);
        } catch (IllegalStateException ex) {
            assertThat(ex.getMessage(), is("Duplicate custom persister registration for type: LSC_SOM"));
            return;
        }

        throw new AssertionError("Expected duplicate custom persister registration to fail");
    }

    /**
     * Covers the missing registration use case when a requested custom
     * persister type is not present in the registry.
     */
    @Test
    public void shouldFailWhenTypeIsMissing() {
        CustomPersisterRegistry registry = new CustomPersisterRegistry(Mockito.mock(ContextLogger.class));
        try {
            registry.getRequired("UNKNOWN");
        } catch (IllegalArgumentException ex) {
            assertThat(ex.getMessage(), is("No custom persister registered for type: UNKNOWN"));
            return;
        }

        throw new AssertionError("Expected missing custom persister lookup to fail");
    }
}
