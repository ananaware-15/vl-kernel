package com.tracelink.dnp.sdk.circuitbreaker.config;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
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

import java.util.HashSet;
import java.util.List;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.junit.MatcherAssert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TLCircuitBreakerConfigTest {

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TLCircuitBreakerConfigTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TLCircuitBreakerConfigTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Test
    public void testFromResourceConfig() {
        float failureRateThreshold = 20.0F;
        float slowCallRateThreshold = 25.0F;
        int minimumNumberOfCalls = 10;
        long slowCallDurationThresholdMs = 45000;
        int permittedNumberOfCallsInHalfOpenState = 20;
        int slidingWindowSize = 120;
        long waitDurationInOpenStateMs = 6000;
        long maxWaitDurationInHalfOpenStateMs = 130000;
        List<String> recordExceptions = Lists.newArrayList("Exception1.class", "Exception2.class");

        String json = new JsonObject()
                .put("failureRateThreshold", failureRateThreshold)
                .put("slowCallRateThreshold", slowCallRateThreshold)
                .put("minimumNumberOfCalls", minimumNumberOfCalls)
                .put("slowCallDurationThresholdMs", slowCallDurationThresholdMs)
                .put("permittedNumberOfCallsInHalfOpenState", permittedNumberOfCallsInHalfOpenState)
                .put("slidingWindowSize", slidingWindowSize)
                .put("waitDurationInOpenStateMs", waitDurationInOpenStateMs)
                .put("maxWaitDurationInHalfOpenStateMs", maxWaitDurationInHalfOpenStateMs)
                .put("recordExceptions", Lists.newArrayList(recordExceptions))
                .toString();

        JsonObject jsonObject = JsonObject.fromJson(json).orElseThrow(RuntimeException::new);

        TLCircuitBreakerConfig config = TLCircuitBreakerConfig.fromResourceConfig(jsonObject);
        assertThat(config, is(notNullValue()));
        assertThat(config.getFailureRateThreshold(), is(failureRateThreshold));
        assertThat(config.getSlowCallRateThreshold(), is(slowCallRateThreshold));
        assertThat(config.getMinimumNumberOfCalls(), is(minimumNumberOfCalls));
        assertThat(config.getSlowCallDurationThresholdMs(), is(slowCallDurationThresholdMs));
        assertThat(config.getPermittedNumberOfCallsInHalfOpenState(), is(permittedNumberOfCallsInHalfOpenState));
        assertThat(config.getSlidingWindowSize(), is(slidingWindowSize));
        assertThat(config.getWaitDurationInOpenStateMs(), is(waitDurationInOpenStateMs));
        assertThat(config.getMaxWaitDurationInHalfOpenStateMs(), is(maxWaitDurationInHalfOpenStateMs));
        assertThat(config.getRecordExceptions(), is(recordExceptions));
        assertThat(config.getDependsOn(), is(new HashSet<>()));
    }

    @Test
    public void testFromHandlerConfig() {
        float failureRateThreshold = 20.0F;
        float slowCallRateThreshold = 25.0F;
        int minimumNumberOfCalls = 10;
        long slowCallDurationThresholdMs = 45000;
        int permittedNumberOfCallsInHalfOpenState = 20;
        int slidingWindowSize = 120;
        long waitDurationInOpenStateMs = 6000;
        List<String> optOut = Lists.newArrayList("TLDB", "S3");

        String json = new JsonObject()
                .put("failureRateThreshold", failureRateThreshold)
                .put("slowCallRateThreshold", slowCallRateThreshold)
                .put("minimumNumberOfCalls", minimumNumberOfCalls)
                .put("slowCallDurationThresholdMs", slowCallDurationThresholdMs)
                .put("permittedNumberOfCallsInHalfOpenState", permittedNumberOfCallsInHalfOpenState)
                .put("slidingWindowSize", slidingWindowSize)
                .put("waitDurationInOpenStateMs", waitDurationInOpenStateMs)
                .put("recordExceptions", Lists.newArrayList())
                .put("optOutResourceBreakers", Lists.newArrayList(optOut))
                .toString();

        JsonObject jsonObject = JsonObject.fromJson(json).orElseThrow(RuntimeException::new);

        TLCircuitBreakerConfig config = TLCircuitBreakerConfig.fromHandlerConfig(jsonObject);
        assertThat(config, is(notNullValue()));
        assertThat(config.getFailureRateThreshold(), is(failureRateThreshold));
        assertThat(config.getSlowCallRateThreshold(), is(slowCallRateThreshold));
        assertThat(config.getMinimumNumberOfCalls(), is(minimumNumberOfCalls));
        assertThat(config.getSlowCallDurationThresholdMs(), is(slowCallDurationThresholdMs));
        assertThat(config.getPermittedNumberOfCallsInHalfOpenState(), is(permittedNumberOfCallsInHalfOpenState));
        assertThat(config.getSlidingWindowSize(), is(slidingWindowSize));
        assertThat(config.getWaitDurationInOpenStateMs(), is(waitDurationInOpenStateMs));
        assertThat(config.getMaxWaitDurationInHalfOpenStateMs(), is(120000L));
        assertThat(config.getRecordExceptions(), is(TLCircuitBreakerConfig.getDefaultRecordExceptions()));
        assertThat(config.getDependsOn(), is(Sets.newHashSet(ResourceCircuitBreakerType.OPA.name(),
                ResourceCircuitBreakerType.REDIS.name(),
                ResourceCircuitBreakerType.ELASTICSEARCH.name(),
                ResourceCircuitBreakerType.KAFKA.name())));
    }
}
