package io.vertx.core.tracelink.impl.launcher;

import io.vertx.core.tracelink.spi.launcher.TLCommandFactory;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.MockitoAnnotations;

import java.util.Collection;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

@RunWith(JUnit4.class)
public class TLServiceCommandFactoryLoaderTest {

    private TLServiceCommandFactoryLoader loader;

    @Before
    public void setUp() {
        MockitoAnnotations.initMocks(this);

        loader = new TLServiceCommandFactoryLoader();
    }

    @Test
    public void testLookup() {
        Collection<TLCommandFactory<?>> commandFactories = loader.lookup();

        assertNotNull(commandFactories);
        assertEquals(2, commandFactories.size());
    }
}
