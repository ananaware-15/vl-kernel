package io.vertx.core.tracelink.impl.launcher;

import io.vertx.core.cli.CLI;
import io.vertx.core.cli.CommandLine;
import io.vertx.core.tracelink.spi.launcher.TLCommand;
import io.vertx.core.tracelink.spi.launcher.TLCommandFactory;
import io.vertx.core.tracelink.spi.launcher.TLCommandFactoryLookup;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@RunWith(JUnit4.class)
public class TLVertxCommandLauncherTest {

    private static final ByteArrayOutputStream OUT_CONTENT = new ByteArrayOutputStream();
    private static final PrintStream ORIGINAL_OUT = System.out;

    @Mock
    private TLCommandFactory mockCommandFactory;

    @Mock
    private CLI mockCli;

    @Mock
    private TLCommand mockCommand;

    @Captor
    private ArgumentCaptor<CommandLine> commandLineCaptor;

    private TLVertxCommandLauncher launcher;

    @Before
    public void setUp() {
        MockitoAnnotations.initMocks(this);
        System.setOut(new PrintStream(OUT_CONTENT));

        when(mockCli.getName()).thenReturn("testCommand");
        when(mockCommandFactory.define()).thenReturn(mockCli);
        when(mockCommandFactory.create(any())).thenReturn(mockCommand);

        TLCommandFactoryLookup factoryLookup = () -> Collections.singletonList(mockCommandFactory);
        launcher = new TLVertxCommandLauncher(Collections.singletonList(factoryLookup));
    }

    @After
    public void tearDown() {
        System.setOut(ORIGINAL_OUT);
    }

    @Test
    public void testExecute_commandFound() {
        // Given
        String commandName = "testCommand";
        String[] args = {"arg1", "arg2"};

        // When
        when(mockCli.parse(anyList())).thenAnswer(inv -> {
            List<String> arguments = inv.getArgument(0);
            CommandLine commandLine = mock(CommandLine.class);
            when(commandLine.allArguments()).thenReturn(arguments);
            return commandLine;
        });
        launcher.execute(commandName, args);

        // Then
        verify(mockCommandFactory).create(commandLineCaptor.capture());
        CommandLine commandLine = commandLineCaptor.getValue();
        assertEquals(Arrays.asList("arg1", "arg2"), commandLine.allArguments());
        verify(mockCommand).setUp(any());
        verify(mockCommand).run();
        verify(mockCommand).tearDown();    }

    @Test
    public void testExecute_commandNotFound() {
        // Given
        String commandName = "unknownCommand";
        String[] args = {};

        // When
        launcher.execute(commandName, args);

        // Then
        verify(mockCommandFactory, never()).create(any());
        verifyNoMoreInteractions(mockCommand);
        String systemOutContent = OUT_CONTENT.toString();
        assertTrue(systemOutContent.contains("The command 'unknownCommand' is not a valid command."));
    }

    @Test
    public void testExecute_helpOption() {
        // Given
        String commandName = "testCommand";
        String[] args = {"--help"};

        // When
        launcher.execute(commandName, args);

        // Then
        verify(mockCommandFactory, never()).create(any());
        verifyNoMoreInteractions(mockCommand);
    }

    @Test
    public void testExecute_versionOption() {
        // Given
        String commandName = "version";
        String[] args = {};

        // When
        launcher.execute(commandName, args);

        // Then
        verify(mockCommandFactory, never()).create(any());
        verifyNoMoreInteractions(mockCommand);
    }
}
