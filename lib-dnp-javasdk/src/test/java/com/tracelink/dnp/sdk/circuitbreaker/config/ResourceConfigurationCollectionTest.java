package com.tracelink.dnp.sdk.circuitbreaker.config;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.ResourceCircuitBreakerConfigurationTypeDefinition;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.apache.commons.lang3.RandomUtils.nextFloat;
import static org.apache.commons.lang3.RandomUtils.nextInt;
import static org.apache.commons.lang3.RandomUtils.nextLong;
import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.junit.MatcherAssert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class ResourceConfigurationCollectionTest {

    @Test
    public void testGetConfig() {
        ResourceConfigurationCollection collection = new ResourceConfigurationCollection();

        KernelConfigurationSettingsTypeDefinition kernelConfig = createKernelConfig();
        collection.updateConfig(kernelConfig);

        TLCircuitBreakerConfig breakerConfig = collection.getConfig(TLDBClientRx.class);
        assertThat(breakerConfig, is(notNullValue()));

        ResourceCircuitBreakerConfigurationTypeDefinition tldbConfig = kernelConfig.getTldbCircuitBreaker();
        assertThat(breakerConfig.getFailureRateThreshold(), is(tldbConfig.getFailureRateThreshold()));
        assertThat(breakerConfig.getSlowCallRateThreshold(), is(tldbConfig.getSlowCallRateThreshold()));
        assertThat(breakerConfig.getSlowCallDurationThresholdMs(), is(tldbConfig.getSlowCallDurationThresholdMs()));
        assertThat(breakerConfig.getMinimumNumberOfCalls(), is(tldbConfig.getMinimumNumberOfCalls()));
        assertThat(breakerConfig.getSlidingWindowSize(), is(tldbConfig.getSlidingWindowSize()));
        assertThat(breakerConfig.getPermittedNumberOfCallsInHalfOpenState(), is(tldbConfig.getPermittedNumberOfCallsInHalfOpenState()));
        assertThat(breakerConfig.getWaitDurationInOpenStateMs(), is(tldbConfig.getWaitDurationInOpenStateMs()));
        assertThat(breakerConfig.getSlidingWindowType(), is(not(blankOrNullString())));
    }

    @Test
    public void testGetConfigFromDefaults() {
        ResourceConfigurationCollection collection = new ResourceConfigurationCollection();

        TLCircuitBreakerConfig breakerConfig = collection.getConfig(TLDBClientRx.class);
        assertThat(breakerConfig, is(notNullValue()));
        assertThat(breakerConfig.getFailureRateThreshold(), is(greaterThan(0.0F)));
        assertThat(breakerConfig.getSlowCallRateThreshold(), is(greaterThan(0.0F)));
        assertThat(breakerConfig.getSlowCallDurationThresholdMs(), is(greaterThan(0L)));
        assertThat(breakerConfig.getMinimumNumberOfCalls(), is(greaterThan(0)));
        assertThat(breakerConfig.getSlidingWindowSize(), is(greaterThan(0)));
        assertThat(breakerConfig.getPermittedNumberOfCallsInHalfOpenState(), is(greaterThan(0)));
        assertThat(breakerConfig.getWaitDurationInOpenStateMs(), is(greaterThan(0L)));
        assertThat(breakerConfig.getSlidingWindowType(), is(not(blankOrNullString())));
    }

    private static KernelConfigurationSettingsTypeDefinition createKernelConfig() {
        return new KernelConfigurationSettingsTypeDefinition()
                .withTldbCircuitBreaker(createResourceConfig())
                .withOpaCircuitBreaker(createResourceConfig())
                .withS3CircuitBreaker(createResourceConfig())
                .withElasticsearchCircuitBreaker(createResourceConfig())
                .withRedisCircuitBreaker(createResourceConfig())
                .withKafkaCircuitBreaker(createResourceConfig());
    }

    private static ResourceCircuitBreakerConfigurationTypeDefinition createResourceConfig() {
        return new ResourceCircuitBreakerConfigurationTypeDefinition()
                .withFailureRateThreshold(nextFloat(10.0F, 50.0F))
                .withSlowCallRateThreshold(nextFloat(10.0F, 50.0F))
                .withSlowCallDurationThresholdMs(nextLong(5000, 6000))
                .withMinimumNumberOfCalls(nextInt(10, 50))
                .withSlidingWindowSize(nextInt(10, 50))
                .withPermittedNumberOfCallsInHalfOpenState(nextInt(5, 20))
                .withWaitDurationInOpenStateMs(nextLong(4000, 6000))
                .withRecordExceptions(Lists.newArrayList("EX1.class", "EX2.class"));
    }
}
