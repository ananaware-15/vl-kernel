package com.tracelink.dnp.sdk.circuitbreaker.config;

import com.tracelink.dnp.sdk.circuitbreaker.ResourceCircuitBreakerType;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.junit.MatcherAssert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class DefaultConfigurationTest {

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DefaultConfigurationTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DefaultConfigurationTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Test
    public void testGetBaseConfig() {
        JsonObject baseConfig = DefaultConfiguration.getBaseConfig();
        assertThat(baseConfig, is(notNullValue()));

        // Modify it and make sure the default does not change
        baseConfig.put(DefaultConfigurationTest.class.getSimpleName(), DefaultConfigurationTest.class.getName());
        assertThat(baseConfig, is(not(DefaultConfiguration.getBaseConfig())));
    }

    @Test
    public void testGetResourceConfig() {
        JsonObject tldbConfig = DefaultConfiguration.getResourceConfig(ResourceCircuitBreakerType.TLDB);
        assertThat(tldbConfig, is(notNullValue()));
        List<String> recordExceptionsTLDB = tldbConfig.listAt("recordExceptions", String.class);

        // Modify it and make sure the default does not change
        tldbConfig.put(DefaultConfigurationTest.class.getSimpleName(), DefaultConfigurationTest.class.getName());
        assertThat(tldbConfig, is(not(DefaultConfiguration.getResourceConfig(ResourceCircuitBreakerType.TLDB))));

        // Verify that it has an updated "recordExceptions" list compared to the default
        JsonObject baseConfig = DefaultConfiguration.getBaseConfig();
        assertThat(baseConfig, is(notNullValue()));
        List<String> recordExceptionsBase = baseConfig.listAt("recordExceptions", String.class);

        assertThat(recordExceptionsTLDB, is(not(recordExceptionsBase)));
    }

    @Test
    public void testGetHandlerConfig() {
        JsonObject handlerConfig = DefaultConfiguration.getHandlerConfig();
        assertThat(handlerConfig, is(notNullValue()));
        int maxWaitHandler = handlerConfig.getInteger("maxWaitDurationInHalfOpenStateMs");
        assertThat(maxWaitHandler, is(0));

        // Modify it and make sure the default does not change
        handlerConfig.put(DefaultConfigurationTest.class.getSimpleName(), DefaultConfigurationTest.class.getName());
        assertThat(handlerConfig, is(not(DefaultConfiguration.getHandlerConfig())));

        // Verify that it has an updated "maxWaitDurationInHalfOpenStateMs" compared to the default
        JsonObject baseConfig = DefaultConfiguration.getBaseConfig();
        assertThat(baseConfig, is(notNullValue()));
        int maxWaitBase = baseConfig.getInteger("maxWaitDurationInHalfOpenStateMs");
        assertThat(maxWaitHandler, is(not(maxWaitBase)));
    }
}
