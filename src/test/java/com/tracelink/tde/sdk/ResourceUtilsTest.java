package com.tracelink.tde.sdk;

import com.tracelink.tde.api.functional.Try;
import com.tracelink.tde.sdk.utils.ResourceUtils;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.ext.unit.junit.VertxUnitRunner;
import junit.framework.TestCase;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import java.io.IOException;
import java.nio.file.Path;


@RunWith(VertxUnitRunner.class)
public class ResourceUtilsTest extends TestCase {

    protected final Logger logger = LoggerFactory.getLogger(ResourceUtilsTest.class);

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", com.tracelink.tde.sdk.eventHandlers.EventHandlerJarTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", com.tracelink.tde.sdk.eventHandlers.EventHandlerJarTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Test
    public void testUnzipJar() throws InterruptedException, IOException, ClassNotFoundException {
        final Try<Path> opath = ResourceUtils.expandJarToTempDirectory(getClass().getClassLoader().getResource("jars/test_handler.jar").getFile());
        assertTrue(opath.isSuccess());
        System.out.println("Output:" + opath);
    }
}

