package com.tracelink.dnp.sdk.circuitbreaker.config;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.circuitbreaker.ResourceCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.junit.MatcherAssert.assertThat;
import static org.junit.Assert.assertTrue;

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
        assertThat(maxWaitHandler, is(120000));

        // Modify it and make sure the default does not change
        handlerConfig.put("maxWaitDurationInHalfOpenStateMs", maxWaitHandler + 100);
        assertThat(handlerConfig, is(not(DefaultConfiguration.getHandlerConfig())));

        // Verify that it has an updated "maxWaitDurationInHalfOpenStateMs" compared to the default
        JsonObject baseConfig = DefaultConfiguration.getBaseConfig();
        assertThat(baseConfig, is(notNullValue()));
        int maxWaitBase = baseConfig.getInteger("maxWaitDurationInHalfOpenStateMs");
        assertThat(maxWaitHandler, is(maxWaitBase));
    }

    @Test
    public void testModuleHealthConfig() {
        JsonObject startConfig = DefaultConfiguration.getModuleHealthConfig();
        assertThat(startConfig, is(notNullValue()));
        var optOut = startConfig.getJsonArray("optOutResourceBreakers");
        assertThat(optOut, is(notNullValue()));
        assertThat(optOut.size(), is(ResourceCircuitBreakerType.values().length));

        List<String> breakerTypes = Lists.newArrayList(ResourceCircuitBreakerType.values()).stream()
                .map(ResourceCircuitBreakerType::name)
                .collect(Collectors.toList());
        optOut.stream().forEach(breaker -> assertTrue(breakerTypes.contains(breaker.toString())));
    }

    @Test
    public void testModuleStartConfig() {
        JsonObject startConfig = DefaultConfiguration.getModuleStartConfig();
        assertThat(startConfig, is(notNullValue()));
        var optOut = startConfig.getJsonArray("optOutResourceBreakers");
        assertThat(optOut, is(notNullValue()));
        assertThat(optOut.size(), is(ResourceCircuitBreakerType.values().length));

        List<String> breakerTypes = Lists.newArrayList(ResourceCircuitBreakerType.values()).stream()
                .map(ResourceCircuitBreakerType::name)
                .collect(Collectors.toList());
        optOut.stream().forEach(breaker -> assertTrue(breakerTypes.contains(breaker.toString())));
    }

    @Test
    public void testGetConfigForType() {
        Arrays.stream(TLCircuitBreakerType.values()).forEach(breakerType -> {
            JsonObject config = DefaultConfiguration.getConfigForType(breakerType);
            JsonObject testConfig = null;
            switch (breakerType) {
                case RESOURCE:
                    testConfig = DefaultConfiguration.getBaseConfig();
                    break;
                case HANDLER:
                    testConfig = DefaultConfiguration.getHandlerConfig();
                    break;
                case MODULE_HEALTH:
                    testConfig = DefaultConfiguration.getModuleHealthConfig();
                    break;
                case MODULE_START:
                    testConfig = DefaultConfiguration.getModuleStartConfig();
                    break;
            }
            assertThat(config, is(testConfig));
        });
    }
}
