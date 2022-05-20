package com.tracelink.dnp.sdk.models;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv3.HandlerCircuitBreakerConfigurationTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv3.OptOutResourceBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.ResourceCircuitBreakerType;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.vertx.core.json.Json;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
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
    public void testFromConfig() throws Throwable {
        float failureRateThreshold = 35.0F;
        float slowCallRateThreshold = 40.0F;
        long slowCallDurationThresholdMs = 29000;
        int permittedNumberOfCallsInHalfOpenState = 11;
        long waitDurationInOpenStateMs = 5100;

        Map<String, Object> breakerConfigMap = Map.of(
                "failureRateThreshold", failureRateThreshold,
                "slowCallRateThreshold", slowCallRateThreshold,
                "slowCallDurationThresholdMs", slowCallDurationThresholdMs,
                "permittedNumberOfCallsInHalfOpenState", permittedNumberOfCallsInHalfOpenState,
                "waitDurationInOpenStateMs", waitDurationInOpenStateMs
        );
        Map<String, Object> configMap = Map.of(
                "foo", "bar",
                "eventCircuitBreakerConfig", breakerConfigMap
        );

        String configMapJson = Json.encode(configMap);
        JsonObject config = JsonObject.fromJson(configMapJson).orElseThrow(ex -> ex);

        TLCircuitBreakerConfig breakerConfig = TLCircuitBreakerConfig.fromConfig(config.getMap());
        assertThat(breakerConfig, is(notNullValue()));
        assertThat(breakerConfig.getFailureRateThreshold(), is(failureRateThreshold));
        assertThat(breakerConfig.getSlowCallRateThreshold(), is(slowCallRateThreshold));
        assertThat(breakerConfig.getSlowCallDurationThresholdMs(), is(slowCallDurationThresholdMs));
        assertThat(breakerConfig.getMinimumNumberOfCalls(), is(50));
        assertThat(breakerConfig.getPermittedNumberOfCallsInHalfOpenState(), is(permittedNumberOfCallsInHalfOpenState));
        assertThat(breakerConfig.getSlidingWindowSize(), is(50));
        assertThat(breakerConfig.getWaitDurationInOpenStateMs(), is(waitDurationInOpenStateMs));

        Duration slowCallDurationThreshold = breakerConfig.getSlowCallDurationThreshold();
        assertThat(slowCallDurationThreshold, is(notNullValue()));
        assertThat(slowCallDurationThreshold.toMillis(), is(slowCallDurationThresholdMs));

        Duration waitDurationInOpenState = breakerConfig.getWaitDurationInOpenState();
        assertThat(waitDurationInOpenState, is(notNullValue()));
        assertThat(waitDurationInOpenState.toMillis(), is(waitDurationInOpenStateMs));
    }

    @Test
    public void testFromConfigString() throws Throwable {
        float failureRateThreshold = 100.0F;
        float slowCallRateThreshold = 100.0F;

        Map<String, Object> breakerConfigMap = Map.of(
                "failureRateThreshold", failureRateThreshold,
                "slowCallRateThreshold", slowCallRateThreshold
        );
        Map<String, Object> configMap = Map.of(
                "foo", "bar",
                "eventCircuitBreakerConfig", Json.encode(breakerConfigMap)
        );

        String configMapJson = Json.encode(configMap);
        JsonObject config = JsonObject.fromJson(configMapJson).orElseThrow(ex -> ex);

        TLCircuitBreakerConfig breakerConfig = TLCircuitBreakerConfig.fromConfig(config.getMap());
        assertThat(breakerConfig, is(notNullValue()));
        assertThat(breakerConfig.getFailureRateThreshold(), is(failureRateThreshold));
        assertThat(breakerConfig.getSlowCallRateThreshold(), is(slowCallRateThreshold));
        assertThat(breakerConfig.getSlowCallDurationThresholdMs(), is(30000L));
        assertThat(breakerConfig.getMinimumNumberOfCalls(), is(50));
        assertThat(breakerConfig.getPermittedNumberOfCallsInHalfOpenState(), is(10));
        assertThat(breakerConfig.getSlidingWindowSize(), is(50));
        assertThat(breakerConfig.getWaitDurationInOpenStateMs(), is(5000L));

        Duration slowCallDurationThreshold = breakerConfig.getSlowCallDurationThreshold();
        assertThat(slowCallDurationThreshold, is(notNullValue()));
        assertThat(slowCallDurationThreshold.toMillis(), is(30000L));

        Duration waitDurationInOpenState = breakerConfig.getWaitDurationInOpenState();
        assertThat(waitDurationInOpenState, is(notNullValue()));
        assertThat(waitDurationInOpenState.toMillis(), is(5000L));
    }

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
    }
}
