package io.vertx.core.tracelink.spi.launcher;

import io.vertx.core.cli.CLIException;
import io.vertx.core.cli.CommandLine;
import io.vertx.core.tracelink.impl.launcher.TLVertxCommandLauncher;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;

import java.io.File;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

@RunWith(MockitoJUnitRunner.class)
public class TLDefaultCommandTest {

    private final AtomicBoolean called = new AtomicBoolean(false);
    private TLDefaultCommand command;

    @Before
    public void setUp() {
        command = new TestDefaultCommandWithSystemProperties(called);
    }

    @After
    public void tearDown() {
        called.set(false);
        command.tearDown();
    }

    @Test
    public void testRun() throws CLIException {
        command.run();
        assertTrue(called.get());
    }

    @Test
    public void testCwd() {
        File file = command.getCwd();
        assertNotNull(file);
        assertEquals(".", file.getPath());

        File newCwd = new File("new/cwd");
        command.setCwd(newCwd);
        assertEquals("new/cwd", command.getCwd().getPath());
    }

    @Test
    public void testSetUp() {
        TLVertxCommandLauncher launcher = Mockito.mock(TLVertxCommandLauncher.class);
        CommandLine commandLine = Mockito.mock(CommandLine.class);
        TLExecutionContext ec = new TLExecutionContext(command, launcher, commandLine);
        command.setSystemProps(List.of("key1=value1", "key2=value2"));
        command.setUp(ec);
    }

    @Test
    public void testOut() {
        TLVertxCommandLauncher launcher = Mockito.mock(TLVertxCommandLauncher.class);
        Mockito.when(launcher.getPrintStream()).thenReturn(System.out);
        CommandLine commandLine = Mockito.mock(CommandLine.class);
        TLExecutionContext ec = new TLExecutionContext(command, launcher, commandLine);
        command.setUp(ec);
        assertNotNull(command.out());
    }

    private static class TestDefaultCommandWithSystemProperties extends TLDefaultCommand {
        private final AtomicBoolean called;

        TestDefaultCommandWithSystemProperties(AtomicBoolean called) {
            this.called = called;
        }

        @Override
        public void run() throws CLIException {
            called.set(true);
        }
    }
}
