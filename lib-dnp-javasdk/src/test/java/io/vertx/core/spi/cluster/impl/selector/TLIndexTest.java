package io.vertx.core.spi.cluster.impl.selector;

import org.junit.Before;
import org.junit.Test;
import static org.junit.Assert.assertEquals;

public class TLIndexTest {

    private TLIndex index;

    @Before
    public void setUp() {
        index = new TLIndex(10); // Assuming a max value of 10
    }

    @Test
    public void testNextVal() {
        assertEquals(0, index.nextVal());
        assertEquals(1, index.nextVal());
        assertEquals(2, index.nextVal());
        // ... and so on
    }

    @Test
    public void testApplyAsInt() {
        assertEquals(2, index.applyAsInt(1));
        assertEquals(3, index.applyAsInt(2));
        assertEquals(4, index.applyAsInt(3));
        assertEquals(0, index.applyAsInt(9));
    }
}
