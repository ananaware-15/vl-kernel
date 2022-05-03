package com.tracelink.dnp.sdk.models;

import com.tracelink.dnp.utils.parser.JsonObject;
import io.vertx.core.json.Json;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.time.Duration;
import java.util.Map;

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
}
