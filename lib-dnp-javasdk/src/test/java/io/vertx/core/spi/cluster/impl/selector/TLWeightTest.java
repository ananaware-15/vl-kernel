package io.vertx.core.spi.cluster.impl.selector;

import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class TLWeightTest {

    private TLWeight weight;

    @Before
    public void setUp() {
        weight = new TLWeight(5);
    }

    @Test
    public void testValue() {
        assertEquals(5, weight.value());
    }

    @Test
    public void testIncrement() {
        weight.increment();
        assertEquals(6, weight.value());
    }

    @Test
    public void testCompareTo() {
        TLWeight otherWeight = new TLWeight(7);
        assertTrue(weight.compareTo(otherWeight) < 0);
        assertTrue(otherWeight.compareTo(weight) > 0);
        assertTrue(weight.compareTo(weight) == 0);
    }
}
