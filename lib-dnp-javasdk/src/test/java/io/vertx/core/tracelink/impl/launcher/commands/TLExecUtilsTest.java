package io.vertx.core.tracelink.impl.launcher.commands;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

import java.security.Permission;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@RunWith(JUnit4.class)
public class TLExecUtilsTest {

    private static final String OS_NAME = System.getProperty("os.name");
    private static final SecurityManager INIT_SECURITY_MANAGER = System.getSecurityManager();

    @BeforeClass
    public static void beforeAll() {
        System.setProperty("os.name", "Linux Mint 19.3");
        System.setSecurityManager(new NoExitSecurityManager());
    }

    @AfterClass
    public static void afterAll() {
        System.setProperty("os.name", OS_NAME);
        System.setSecurityManager(INIT_SECURITY_MANAGER);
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
        try {
            TLExecUtils.exit(0);
            fail("Expected SecurityException");
        } catch (SecurityException e) {
            assertEquals("Exit cannot be tested in this environment", e.getMessage());
        }
    }

    @Test
    public void testExitBecauseOfVertxInitializationIssue() {
        try {
            TLExecUtils.exitBecauseOfVertxInitializationIssue();
            fail("Expected SecurityException");
        } catch (SecurityException e) {
            assertEquals("Exit cannot be tested in this environment", e.getMessage());
        }
    }

    @Test
    public void testExitBecauseOfVertxDeploymentIssue() {
        try {
            TLExecUtils.exitBecauseOfVertxDeploymentIssue();
            fail("Expected SecurityException");
        } catch (SecurityException e) {
            assertEquals("Exit cannot be tested in this environment", e.getMessage());
        }
    }

    @Test
    public void testExitBecauseOfProcessIssue() {
        try {
            TLExecUtils.exitBecauseOfProcessIssue();
            fail("Expected SecurityException");
        } catch (SecurityException e) {
            assertEquals("Exit cannot be tested in this environment", e.getMessage());
        }
    }

    @Test
    public void testExitBecauseOfSystemConfigurationIssue() {
        try {
            TLExecUtils.exitBecauseOfSystemConfigurationIssue();
            fail("Expected SecurityException");
        } catch (SecurityException e) {
            assertEquals("Exit cannot be tested in this environment", e.getMessage());
        }
    }

    private static class NoExitSecurityManager extends SecurityManager {
        @Override
        public void checkPermission(Permission perm) {
        }

        @Override
        public void checkExit(int status) {
            throw new SecurityException("Exit cannot be tested in this environment");
        }
    }
}
