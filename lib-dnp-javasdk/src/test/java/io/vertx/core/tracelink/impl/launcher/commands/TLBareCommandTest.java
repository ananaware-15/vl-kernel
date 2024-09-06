package io.vertx.core.tracelink.impl.launcher.commands;

import io.vertx.core.json.JsonObject;
import io.vertx.core.tracelink.spi.launcher.TLExecutionContext;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mockito;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

@RunWith(JUnit4.class)
public class TLBareCommandTest {

    private TLBareCommand bareCommand;

    @Before
    public void setUp() {
        bareCommand = Mockito.spy(new TLBareCommand());
    }

    @Test
    public void testSetQuorum() {
        bareCommand.setQuorum(5);
        assertEquals(5, bareCommand.quorum);
    }

    @Test
    public void testSetHAGroup() {
        bareCommand.setHAGroup("myGroup");
        assertEquals("myGroup", bareCommand.haGroup);
    }

    @Test
    public void testSetClusterPort() {
        bareCommand.setClusterPort(1234);
        assertEquals(1234, bareCommand.clusterPort);
    }

    @Test
    public void testSetClusterHost() {
        bareCommand.setClusterHost("localhost");
        assertEquals("localhost", bareCommand.clusterHost);
    }

    @Test
    public void testSetClusterPublicPort() {
        bareCommand.setClusterPublicPort(5678);
        assertEquals(5678, bareCommand.clusterPublicPort);
    }

    @Test
    public void testSetClusterPublicHost() {
        bareCommand.setClusterPublicHost("publicHost");
        assertEquals("publicHost", bareCommand.clusterPublicHost);
    }

    @Test
    public void testSetVertxOptions_jsonString() {
        String jsonString = "{\"eventBusOptions\": {\"host\": \"myHost\"}, \"metricsOptions\": {\"enabled\": true}}";
        bareCommand.setVertxOptions(jsonString);
        JsonObject optionsJson = bareCommand.getJsonFromFileOrString(jsonString, "options");
        assertNotNull(optionsJson);
        assertEquals("myHost", optionsJson.getJsonObject("eventBusOptions").getString("host"));
        assertTrue(optionsJson.getJsonObject("metricsOptions").getBoolean("enabled"));
    }

    @Test
    public void testIsClustered() {
        assertTrue(bareCommand.isClustered());
    }

    @Test
    public void testGetHA() {
        assertTrue(bareCommand.getHA());
    }

    @Test
    public void testRun() {
        Mockito.when(bareCommand.isClustered()).thenReturn(false);
        TLExecutionContext context = mock(TLExecutionContext.class);
        bareCommand.setExecutionContext(context);
        bareCommand.run();
    }
}
