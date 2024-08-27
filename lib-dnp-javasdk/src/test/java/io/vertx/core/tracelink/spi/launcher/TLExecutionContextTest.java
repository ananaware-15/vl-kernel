package io.vertx.core.tracelink.spi.launcher;

import io.vertx.core.cli.CLI;
import io.vertx.core.cli.CommandLine;
import io.vertx.core.tracelink.impl.launcher.TLVertxCommandLauncher;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.io.PrintStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class TLExecutionContextTest {

    @Mock
    private TLCommand command;

    @Mock
    private TLVertxCommandLauncher launcher;

    @Mock
    private CLI cli;

    @Mock
    private CommandLine commandLine;

    private TLExecutionContext context;

    @Before
    public void setUp() {
        when(commandLine.cli()).thenReturn(cli);
        when(launcher.getPrintStream()).thenReturn(System.out);
        context = new TLExecutionContext(command, launcher, commandLine);
    }

    @Test
    public void testCommand() {
        assertEquals(command, context.command());
    }

    @Test
    public void testLauncher() {
        assertEquals(launcher, context.launcher());
    }

    @Test
    public void testCli() {
        assertEquals(cli, context.cli());
    }

    @Test
    public void testCommandLine() {
        assertEquals(commandLine, context.commandLine());
    }

    @Test
    public void testMain() {
        String value = "testMain";
        context.put("Main", value);
        assertEquals(value, context.main());
    }

    @Test
    public void testGetPrintStream() {
        // Assuming TLVertxCommandLauncher.getPrintStream() returns a PrintStream instance
        PrintStream printStream = context.getPrintStream();
        assertNotNull(printStream);
    }
}
