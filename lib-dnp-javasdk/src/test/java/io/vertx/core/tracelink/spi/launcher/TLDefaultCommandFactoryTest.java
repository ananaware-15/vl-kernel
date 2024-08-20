package io.vertx.core.tracelink.spi.launcher;

import io.vertx.core.cli.CLIException;
import io.vertx.core.cli.CommandLine;
import io.vertx.core.cli.annotations.Description;
import io.vertx.core.cli.annotations.Hidden;
import io.vertx.core.cli.annotations.Name;
import io.vertx.core.cli.annotations.Summary;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;

import static org.junit.Assert.assertNotNull;
import static org.mockito.Mockito.mock;

@RunWith(MockitoJUnitRunner.class)
public class TLDefaultCommandFactoryTest {

    private TLDefaultCommandFactory<TestCommand> factory;

    @Before
    public void setUp() {
        factory = new TLDefaultCommandFactory<>(TestCommand.class, TestCommand::new);
    }

    @Test
    public void testCreate() {
        CommandLine cl = mock(CommandLine.class);
        TestCommand command = factory.create(cl);
        assertNotNull(command);
    }

    @Test
    public void testDefine() {
        assertNotNull(factory.define());
    }

    // Define a test command for testing
    @Summary("Test command")
    @Description("This is a test command")
    @Hidden
    @Name("test")
    private static class TestCommand implements TLCommand {
        @Override
        public void setUp(TLExecutionContext context) throws CLIException {
        }

        @Override
        public void run() throws CLIException {
        }

        @Override
        public void tearDown() throws CLIException {
        }
    }
}
