package io.vertx.core.tracelink.impl.launcher.commands;

import io.vertx.core.cli.CLI;
import io.vertx.core.cli.CLIException;
import io.vertx.core.cli.CommandLine;
import io.vertx.core.cli.Option;
import io.vertx.core.tracelink.spi.launcher.TLExecutionContext;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;

@RunWith(JUnit4.class)
public class TLRunCommandTest {

    @Mock
    private TLExecutionContext executionContext;

    @Mock
    private CommandLine commandLine;

    @Mock
    private CLI mockCLI;

    private TLRunCommand runCommand;

    @Before
    public void setUp() {
        MockitoAnnotations.initMocks(this);
        Mockito.when(executionContext.commandLine()).thenReturn(commandLine);
        Mockito.when(executionContext.cli()).thenReturn(mockCLI);

        runCommand = Mockito.spy(new TLRunCommand());
        runCommand.setExecutionContext(executionContext);
        Mockito.when(runCommand.getHA()).thenReturn(false);
    }

    @Test
    public void testSetUp_clusterOptionsWithoutCluster() {
        Option option = Mockito.mock(Option.class);
        Mockito.when(mockCLI.getOption(eq("cluster-host"))).thenReturn(option);
        Mockito.when(commandLine.isOptionAssigned(eq(option))).thenReturn(true);

        runCommand.setCluster(false);
        runCommand.setClusterHost("localhost");
        runCommand.setClusterPort(1234);
        runCommand.setClusterPublicHost("publichost");
        runCommand.setClusterPublicPort(5678);

        try {
            runCommand.setUp(executionContext);
            fail("Expected CLIException to be thrown");
        } catch (CLIException e) {
            assertEquals("The -cluster-xxx options require -cluster to be enabled", e.getMessage());
        }
    }

    @Test
    public void testSetUp_haOptionsWithoutHA() {
        Mockito.when(commandLine.isOptionAssigned(any())).thenReturn(true);

        runCommand.cluster = true;
        runCommand.ha = false;
        runCommand.setHAGroup("my-group");
        runCommand.setQuorum(3);

        try {
            runCommand.setUp(executionContext);
            fail("Expected CLIException to be thrown");
        } catch (CLIException e) {
            assertEquals("The option -hagroup and -quorum requires -ha to be enabled", e.getMessage());
        }
    }
}
