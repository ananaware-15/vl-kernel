package com.tracelink.dnp.sdk.circuitbreaker.config;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv3.HandlerCircuitBreakerConfigurationTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv3.OptOutResourceBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.ResourceCircuitBreakerType;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.TimeoutException;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.junit.MatcherAssert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TLCircuitBreakerConfigTest {

    @Test
    public void testFromHandlerCircuitBreakerConfigurationTypeDefinition() {
        HandlerCircuitBreakerConfigurationTypeDefinition handlerConfig = new HandlerCircuitBreakerConfigurationTypeDefinition()
                .withFailureRateThreshold(50.0F)
                .withSlowCallRateThreshold(40.0F)
                .withMinimumNumberOfCalls(10)
                .withRecordExceptions(Arrays.asList(InternalServerErrorException.class.getName(), TimeoutException.class.getName()))
                .withOptOutResourceBreakers(Arrays.asList(OptOutResourceBreaker.ELASTICSEARCH, OptOutResourceBreaker.S_3));

        TLCircuitBreakerConfig tlConfig = TLCircuitBreakerConfig.fromConfig(handlerConfig);
        assertThat(tlConfig, is(notNullValue()));
        assertThat(tlConfig.getFailureRateThreshold(), is(handlerConfig.getFailureRateThreshold()));
        assertThat(tlConfig.getSlowCallRateThreshold(), is(handlerConfig.getSlowCallRateThreshold()));
        assertThat(tlConfig.getMinimumNumberOfCalls(), is(handlerConfig.getMinimumNumberOfCalls()));
        assertThat(tlConfig.getRecordExceptions(), is(handlerConfig.getRecordExceptions()));

        int numBreakerTypes = ResourceCircuitBreakerType.values().length;
        assertThat(tlConfig.getDependsOn().size(), is(numBreakerTypes - handlerConfig.getOptOutResourceBreakers().size()));

        Set<String> expectedDependsOn = Sets.newHashSet(ResourceCircuitBreakerType.TLDB.name(),
                ResourceCircuitBreakerType.OPA.name(),
                ResourceCircuitBreakerType.REDIS.name(),
                ResourceCircuitBreakerType.KAFKA.name());
        assertThat(tlConfig.getDependsOn(), is(expectedDependsOn));

        // Check that values which are not set in the HandlerConfig are using the defaults
        TLCircuitBreakerConfig defaultConfig = new TLCircuitBreakerConfig();
        assertThat(tlConfig.getSlowCallDurationThresholdMs(), is(defaultConfig.getSlowCallDurationThresholdMs()));
        assertThat(tlConfig.getPermittedNumberOfCallsInHalfOpenState(), is(defaultConfig.getPermittedNumberOfCallsInHalfOpenState()));
        assertThat(tlConfig.getSlidingWindowSize(), is(defaultConfig.getSlidingWindowSize()));
        assertThat(tlConfig.getWaitDurationInOpenState(), is(defaultConfig.getWaitDurationInOpenState()));
        assertThat(tlConfig.getMaxWaitDurationInHalfOpenState(), is(Duration.of(0, ChronoUnit.SECONDS)));
    }
}
