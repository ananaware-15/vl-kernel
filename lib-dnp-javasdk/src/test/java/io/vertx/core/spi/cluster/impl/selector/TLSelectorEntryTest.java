package io.vertx.core.spi.cluster.impl.selector;

import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class TLSelectorEntryTest {

    private TLSelectorEntry entry;

    @Before
    public void setUp() {
        entry = new TLSelectorEntry();
    }

    @Test
    public void testIncrement() {
        TLSelectorEntry incrementedEntry = entry.increment();
        assertNotSame(entry, incrementedEntry);
        assertEquals(1, incrementedEntry.counter);
    }

    @Test
    public void testData_nullNodeIds() {
        assertNull(entry.data(null));
    }

    @Test
    public void testData_emptyNodeIds() {
        assertNull(entry.data(new ArrayList<>()));
    }

    @Test
    public void testData_singleNodeId() {
        TLSelectorEntry dataEntry = entry.data(List.of("node1"));
        assertNotSame(entry, dataEntry);
        assertEquals(0, dataEntry.counter);
        assertNotNull(dataEntry.selector);
        assertTrue(dataEntry.selector instanceof TLSimpleRoundRobinSelector);
        assertEquals(5, dataEntry.selector.selectForSend().length());
    }

    @Test
    public void testData_multipleNodeIds() {
        TLSelectorEntry dataEntry = entry.data(List.of("node1", "node2", "node3"));
        assertNotSame(entry, dataEntry);
        assertEquals(0, dataEntry.counter);
        assertNotNull(dataEntry.selector);
        assertTrue(dataEntry.selector instanceof TLSimpleRoundRobinSelector);
        assertEquals(5, dataEntry.selector.selectForSend().length());
    }

    @Test
    public void testShouldInitialize() {
        assertTrue(entry.shouldInitialize());
        TLSelectorEntry incrementedEntry = entry.increment();
        assertFalse(incrementedEntry.shouldInitialize());
    }

    @Test
    public void testIsNotReady() {
        assertTrue(entry.isNotReady());
        TLSelectorEntry dataEntry = entry.data(List.of("node1"));
        assertFalse(dataEntry.isNotReady());
    }
}
