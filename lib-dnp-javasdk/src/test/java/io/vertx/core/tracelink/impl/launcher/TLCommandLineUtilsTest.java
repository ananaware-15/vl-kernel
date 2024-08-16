package io.vertx.core.tracelink.impl.launcher;

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

import static org.junit.Assert.*;

@RunWith(JUnit4.class)
public class TLCommandLineUtilsTest {

    @Before
    public void setUp() {
        // Set the system properties to simulate the command line
        System.setProperty("sun.java.command", "/path/to/java -jar my-app.jar");
        System.setProperty("java.class.path", "/path/to/my-app.jar");
    }

    @Test
    public void testGetJar_fatJarApproach() {
        String jar = TLCommandLineUtils.getJar();
        assertEquals("/path/to/my-app.jar", jar);
    }

    @Test
    public void testGetJar_classpathApproach() {
        System.setProperty("sun.java.command", "/path/to/java -cp /path/to/my-app.jar MyApp");
        String jar = TLCommandLineUtils.getJar();
        assertEquals("/path/to/my-app.jar", jar);
    }

    @Test
    public void testGetJar_noFatJarApproach() {
        System.setProperty("sun.java.command", "/path/to/java MyApp");
        System.setProperty("java.class.path", "/path/to/my-app.jar:/path/to/dependency.jar");
        String jar = TLCommandLineUtils.getJar();
        assertNull(jar);
    }

    @Test
    public void testGetCommand() {
        String command = TLCommandLineUtils.getCommand();
        assertEquals("/path/to/java -jar my-app.jar", command);
    }

    @Test
    public void testGetFirstSegmentOfCommand() {
        String firstSegment = TLCommandLineUtils.getFirstSegmentOfCommand();
        assertEquals("/path/to/java", firstSegment);
    }
}
