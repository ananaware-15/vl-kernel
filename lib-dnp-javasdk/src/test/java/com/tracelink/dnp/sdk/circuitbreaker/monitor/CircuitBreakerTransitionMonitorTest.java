package com.tracelink.dnp.sdk.circuitbreaker.monitor;

import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.sdk.utils.CountDownLatchHelper;
import com.tracelink.dnp.sdk.utils.VerticleMessengerBuilder;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

public class CircuitBreakerTransitionMonitorTest {

    private static final CountDownLatchHelper LATCH_HELPER = new CountDownLatchHelper(1);
    private VerticleMessenger messenger;
    private CircuitBreakerTransitionMonitor monitor;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + CircuitBreakerTransitionMonitorTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + CircuitBreakerTransitionMonitorTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        LATCH_HELPER.reset();
        messenger = VerticleMessengerBuilder.builder()
                .withSubCompleteCallback(LATCH_HELPER::countDown)
                .build(getClass());
        monitor = new CircuitBreakerTransitionMonitor();
        monitor.monitorModule(messenger);
    }

    @After
    public void afterEach() {
        messenger.close();
    }

    @Test
    public void testIsHealthy() {
        // Health check should default to healthy
        assertThat(monitor.isNoneOpen(), is(true));

        // Add a new health check to monitor
        String name = "foo-bar-1.2.3-4";
        monitor.addName(name);

        // Send a message saying this breaker is closed
        CircuitBreakerTransitionMessage message = new CircuitBreakerTransitionMessage(name, TLCircuitBreakerType.MODULE_HEALTH,
                CircuitBreaker.State.OPEN, CircuitBreaker.State.CLOSED);
        messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // Should still be healthy
        assertThat(monitor.isNoneOpen(), is(true));

        // Now open the breaker
        LATCH_HELPER.reset();
        message = new CircuitBreakerTransitionMessage(name, TLCircuitBreakerType.MODULE_HEALTH,
                CircuitBreaker.State.CLOSED, CircuitBreaker.State.FORCED_OPEN);
        messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // Should be unhealthy
        assertThat(monitor.isNoneOpen(), is(false));
    }

    @Test
    public void testRemove() {
        // Add a new health check to monitor
        String name = "foo-bar-1.2.3-4";
        monitor.addName(name);

        // Send a message saying this breaker is open
        CircuitBreakerTransitionMessage message = new CircuitBreakerTransitionMessage(name, TLCircuitBreakerType.MODULE_HEALTH,
                CircuitBreaker.State.CLOSED, CircuitBreaker.State.OPEN);
        messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // Should be unhealthy
        assertThat(monitor.isNoneOpen(), is(false));

        // Remove the health check
        monitor.removeName(name);

        // Should be healthy again
        assertThat(monitor.isNoneOpen(), is(true));
    }

    @Test
    public void testMany() {
        // Create a bunch of health checks to monitor
        List<String> names = IntStream.range(0, 4).mapToObj(i -> uuid()).collect(Collectors.toList());

        // Add each to the monitor list
        names.forEach(monitor::addName);

        // Init each to closed
        LATCH_HELPER.reset(names.size());
        names.stream()
                .map(name -> new CircuitBreakerTransitionMessage(name, TLCircuitBreakerType.MODULE_HEALTH,
                        CircuitBreaker.State.OPEN, CircuitBreaker.State.CLOSED))
                .forEach(msg -> messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, msg));
        assertTrue(LATCH_HELPER.await());

        // Should be healthy
        assertThat(monitor.isNoneOpen(), is(true));

        // Open one of the breakers
        LATCH_HELPER.reset();
        CircuitBreakerTransitionMessage message = new CircuitBreakerTransitionMessage(names.get(0),
                TLCircuitBreakerType.MODULE_HEALTH, CircuitBreaker.State.CLOSED, CircuitBreaker.State.FORCED_OPEN);
        messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // Should be unhealthy
        assertThat(monitor.isNoneOpen(), is(false));

        // Open another breaker
        LATCH_HELPER.reset();
        message = new CircuitBreakerTransitionMessage(names.get(1),
                TLCircuitBreakerType.MODULE_HEALTH, CircuitBreaker.State.CLOSED, CircuitBreaker.State.FORCED_OPEN);
        messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // Should still be unhealthy
        assertThat(monitor.isNoneOpen(), is(false));

        // Close the first breaker
        LATCH_HELPER.reset();
        message = new CircuitBreakerTransitionMessage(names.get(0),
                TLCircuitBreakerType.MODULE_HEALTH, CircuitBreaker.State.FORCED_OPEN, CircuitBreaker.State.CLOSED);
        messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // Should still be unhealthy
        assertThat(monitor.isNoneOpen(), is(false));

        // Close the second breaker
        LATCH_HELPER.reset();
        message = new CircuitBreakerTransitionMessage(names.get(1),
                TLCircuitBreakerType.MODULE_HEALTH, CircuitBreaker.State.FORCED_OPEN, CircuitBreaker.State.CLOSED);
        messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // Should be back to healthy
        assertThat(monitor.isNoneOpen(), is(true));
    }
}
