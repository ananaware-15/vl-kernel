package io.vertx.core.spi.cluster.impl.selector;

import com.google.common.collect.Lists;
import org.junit.Before;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class TLSimpleRoundRobinSelectorTest {

    private TLSimpleRoundRobinSelector selector;

    @Before
    public void setUp() {
        selector = new TLSimpleRoundRobinSelector(Lists.newArrayList("node1", "node2", "node3"));
    }

    @Test
    public void testSelectForSend_multipleNodes() {
        List<String> expectedNodes = Lists.newArrayList("node1", "node2", "node3");
        for (int i = 0; i < expectedNodes.size(); i++) {
            String selectedNode = selector.selectForSend();
            assertTrue(expectedNodes.contains(selectedNode));
            expectedNodes.remove(selectedNode);
        }
    }

    @Test
    public void testSelectForSend_singleNode() {
        selector = new TLSimpleRoundRobinSelector(Lists.newArrayList("singleNode"));
        String selectedNode = selector.selectForSend();
        assertEquals("singleNode", selectedNode);
    }

    @Test
    public void testSelectForPublish() {
        List<String> expectedNodes = Lists.newArrayList("node1", "node2", "node3");
        Iterable<String> selectedNodes = selector.selectForPublish();
        for (String selectedNode : selectedNodes) {
            assertTrue(expectedNodes.contains(selectedNode));
            expectedNodes.remove(selectedNode);
        }
        assertTrue(expectedNodes.isEmpty());
    }
}
