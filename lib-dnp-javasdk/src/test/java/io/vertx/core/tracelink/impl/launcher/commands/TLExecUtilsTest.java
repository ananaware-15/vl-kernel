package io.vertx.core.tracelink.impl.launcher.commands;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.contrib.java.lang.system.ExpectedSystemExit;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@RunWith(JUnit4.class)
public class TLExecUtilsTest {

    private static final String OS_NAME = System.getProperty("os.name");

    @Rule
    public final ExpectedSystemExit exit = ExpectedSystemExit.none();

    @BeforeClass
    public static void beforeAll() {
        System.setProperty("os.name", "Linux Mint 19.3");
    }

    @AfterClass
    public static void afterAll() {
        System.setProperty("os.name", OS_NAME);
    }

    @Test
    public void testQuoteArgument_noQuotes() {
        assertEquals("argument", TLExecUtils.quoteArgument("argument"));
    }

    @Test
    public void testQuoteArgument_singleQuotes() {
        assertEquals("argument", TLExecUtils.quoteArgument("'argument'"));
    }

    @Test
    public void testQuoteArgument_doubleQuotes() {
        assertEquals("argument", TLExecUtils.quoteArgument("\"argument\""));
    }

    @Test
    public void testQuoteArgument_singleQuotesAndDoubleQuotes() {
        try {
            TLExecUtils.quoteArgument("argument\"'");
            fail("Expected IllegalArgumentException");
        } catch (IllegalArgumentException e) {
            assertEquals("Can't handle single and double quotes in same argument", e.getMessage());
        }
    }

    @Test
    public void testQuoteArgument_spaces() {
        assertEquals("\"argument with spaces\"", TLExecUtils.quoteArgument("argument with spaces"));
    }

    @Test
    public void testQuoteArgument_windows() {
        System.setProperty("os.name", "Windows 10");
        assertEquals("\"argument with spaces\"", TLExecUtils.quoteArgument("argument with spaces"));
    }

    @Test
    public void testAddArgument() {
        List<String> args = new ArrayList<>();
        TLExecUtils.addArgument(args, "argument with spaces");
        assertEquals(1, args.size());
        assertEquals("\"argument with spaces\"", args.get(0));
    }

    @Test
    public void testIsWindows() {
        assertFalse(TLExecUtils.isWindows());
    }

    @Test
    public void testIsLinux() {
        assertTrue(TLExecUtils.isLinux());
    }

    @Test
    public void testExit() {
        exit.expectSystemExitWithStatus(0);
        TLExecUtils.exit(0);
    }

    @Test
    public void testExitBecauseOfVertxInitializationIssue() {
        exit.expectSystemExitWithStatus(TLExecUtils.VERTX_INITIALIZATION_EXIT_CODE);
        TLExecUtils.exitBecauseOfVertxInitializationIssue();
    }

    @Test
    public void testExitBecauseOfVertxDeploymentIssue() {
        exit.expectSystemExitWithStatus(TLExecUtils.VERTX_DEPLOYMENT_EXIT_CODE);
        TLExecUtils.exitBecauseOfVertxDeploymentIssue();
    }

    @Test
    public void testExitBecauseOfProcessIssue() {
        exit.expectSystemExitWithStatus(TLExecUtils.PROCESS_ERROR_EXIT_CODE);
        TLExecUtils.exitBecauseOfProcessIssue();
    }

    @Test
    public void testExitBecauseOfSystemConfigurationIssue() {
        exit.expectSystemExitWithStatus(TLExecUtils.SYSTEM_CONFIGURATION_EXIT_CODE);
        TLExecUtils.exitBecauseOfSystemConfigurationIssue();
    }
}
