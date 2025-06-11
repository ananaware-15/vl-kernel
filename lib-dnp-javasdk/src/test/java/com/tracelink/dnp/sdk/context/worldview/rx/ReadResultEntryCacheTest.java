package com.tracelink.dnp.sdk.context.worldview.rx;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import org.junit.Before;
import org.junit.Test;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.powermock.api.mockito.PowerMockito.mock;


public class ReadResultEntryCacheTest {

    private ReadResultEntryCache cache;
    private ReadResultEntry entry;


    @Before
    public void beforeEach() throws Exception {
        cache = new ReadResultEntryCache();
        entry = mock(ReadResultEntry.class);
    }

    @Test
    public void testPutAndGet() {
        cache.put("key1", entry);
        ReadResultEntry result = cache.get("key1");

        assertNotNull(result);
        assertEquals(entry, result);
    }

    @Test
    public void testContains() {
        assertFalse(cache.contains("key1"));
        cache.put("key1", entry);
        assertTrue(cache.contains("key1"));
    }

    @Test
    public void testRemove() {
        cache.put("key1", entry);
        assertTrue(cache.contains("key1"));
        cache.remove("key1");
        assertFalse(cache.contains("key1"));
        assertNull(cache.get("key1"));
    }

    @Test
    public void testClear() {
        cache.put("key1", entry);
        cache.put("key2", entry);
        assertTrue(cache.contains("key1"));
        assertTrue(cache.contains("key2"));

        cache.clear();

        assertFalse(cache.contains("key1"));
        assertFalse(cache.contains("key2"));
        assertNull(cache.get("key1"));
        assertNull(cache.get("key2"));
    }
}
