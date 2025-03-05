package io.vertx.core.spi.cluster.impl.selector;

import org.junit.Before;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class TLNullRoundRobinSelectorTest {

    private TLNullRoundRobinSelector selector;

    @Before
    public void setUp() {
        selector = TLNullRoundRobinSelector.INSTANCE;
    }

    @Test
    public void testSelectForSend() {
        assertNull(selector.selectForSend());
    }

    @Test
    public void testSelectForPublish() {
        assertTrue(selector.selectForPublish() instanceof List);
        assertTrue(((List<?>) selector.selectForPublish()).isEmpty());
    }
}
