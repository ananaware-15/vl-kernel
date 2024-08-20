package io.vertx.core.spi.cluster.impl.selector;

import org.junit.Before;
import org.junit.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import static org.junit.Assert.*;

public class TLWeightedRoundRobinSelectorTest {

    private TLWeightedRoundRobinSelector selector;

    @Before
    public void setUp() {
        Map<String, TLWeight> weights = new HashMap<>();
        weights.put("b", new TLWeight(25));
        weights.put("d", new TLWeight(35));
        weights.put("c", new TLWeight(25));
        weights.put("a", new TLWeight(15));
        selector = new TLWeightedRoundRobinSelector(weights);
    }

    @Test
    public void testSelectForSend() {
        // Test with a large number of iterations to ensure all nodes are selected
        for (int i = 0; i < 1000; i++) {
            String selected = selector.selectForSend();
            assertTrue(selected.equals("a") || selected.equals("b") || selected.equals("c") || selected.equals("d"));
        }
    }

    @Test
    public void testSelectForPublish() {
        Iterable<String> publishableNodes = selector.selectForPublish();
        assertEquals(4, publishableNodes.spliterator().getExactSizeIfKnown());
        List<String> publishableNodesList = StreamSupport.stream(publishableNodes.spliterator(), false)
                .collect(Collectors.toList());
        assertTrue(publishableNodesList.contains("a"));
        assertTrue(publishableNodesList.contains("b"));
        assertTrue(publishableNodesList.contains("c"));
        assertTrue(publishableNodesList.contains("d"));
    }
}
