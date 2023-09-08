package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.sdk.utils.CountDownLatchHelper;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.VerticleMessengerBuilder;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.reactivex.schedulers.Schedulers;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class})
public class ModuleHealthCheckMonitorTest {

    private static final CountDownLatchHelper LATCH_HELPER = new CountDownLatchHelper(1);
    private VerticleMessenger messenger;
    private ModuleHealthCheckMonitor monitor;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + ModuleHealthCheckMonitorTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + ModuleHealthCheckMonitorTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        LATCH_HELPER.reset();
        TestUtils.setupThreading();
        messenger = VerticleMessengerBuilder.builder()
                .withSubCompleteCallback(LATCH_HELPER::countDown)
                .build(getClass());
        monitor = new ModuleHealthCheckMonitor(messenger);
    }

    @After
    public void afterEach() {
        messenger.close();
    }

    @Test
    public void testIsHealthy() {
        // Health check should default to healthy
        assertThat(monitor.isHealthy(), is(true));

        // Add a new health check to monitor
        String name = "foo-bar-1.2.3-4";
        monitor.addHealthCheckToMonitor(name);

        // Send a message saying this breaker is closed
        CircuitBreakerTransitionMessage message = new CircuitBreakerTransitionMessage(name, TLCircuitBreakerType.MODULE_HEALTH,
                CircuitBreaker.State.OPEN, CircuitBreaker.State.CLOSED);
        messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // Should still be healthy
        assertThat(monitor.isHealthy(), is(true));

        // Now open the breaker
        LATCH_HELPER.reset();
        message = new CircuitBreakerTransitionMessage(name, TLCircuitBreakerType.MODULE_HEALTH,
                CircuitBreaker.State.CLOSED, CircuitBreaker.State.FORCED_OPEN);
        messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // Should be unhealthy
        assertThat(monitor.isHealthy(), is(false));
    }

    @Test
    public void testRemove() {
        // Add a new health check to monitor
        String name = "foo-bar-1.2.3-4";
        monitor.addHealthCheckToMonitor(name);

        // Send a message saying this breaker is open
        CircuitBreakerTransitionMessage message = new CircuitBreakerTransitionMessage(name, TLCircuitBreakerType.MODULE_HEALTH,
                CircuitBreaker.State.CLOSED, CircuitBreaker.State.OPEN);
        messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // Should be unhealthy
        assertThat(monitor.isHealthy(), is(false));

        // Remove the health check
        monitor.removeHealthCheckToMonitor(name);

        // Should be healthy again
        assertThat(monitor.isHealthy(), is(true));
    }

    @Test
    public void testMany() {
        // Create a bunch of health checks to monitor
        List<String> names = IntStream.range(0, 4).mapToObj(i -> uuid()).collect(Collectors.toList());

        // Add each to the monitor list
        names.forEach(monitor::addHealthCheckToMonitor);

        // Init each to closed
        names.stream()
                .map(name -> new CircuitBreakerTransitionMessage(name, TLCircuitBreakerType.MODULE_HEALTH,
                        CircuitBreaker.State.OPEN, CircuitBreaker.State.CLOSED))
                .forEach(msg -> messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, msg));

        // Should be healthy
        assertThat(monitor.isHealthy(), is(true));

        // Open one of the breakers
        LATCH_HELPER.reset(names.size() + 1);
        CircuitBreakerTransitionMessage message = new CircuitBreakerTransitionMessage(names.get(0),
                TLCircuitBreakerType.MODULE_HEALTH, CircuitBreaker.State.CLOSED, CircuitBreaker.State.FORCED_OPEN);
        messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // Should be unhealthy
        assertThat(monitor.isHealthy(), is(false));

        // Open another breaker
        LATCH_HELPER.reset();
        message = new CircuitBreakerTransitionMessage(names.get(1),
                TLCircuitBreakerType.MODULE_HEALTH, CircuitBreaker.State.CLOSED, CircuitBreaker.State.FORCED_OPEN);
        messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // Should still be unhealthy
        assertThat(monitor.isHealthy(), is(false));

        // Close the first breaker
        LATCH_HELPER.reset();
        message = new CircuitBreakerTransitionMessage(names.get(0),
                TLCircuitBreakerType.MODULE_HEALTH, CircuitBreaker.State.FORCED_OPEN, CircuitBreaker.State.CLOSED);
        messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // Should still be unhealthy
        assertThat(monitor.isHealthy(), is(false));

        // Close the second breaker
        LATCH_HELPER.reset();
        message = new CircuitBreakerTransitionMessage(names.get(1),
                TLCircuitBreakerType.MODULE_HEALTH, CircuitBreaker.State.FORCED_OPEN, CircuitBreaker.State.CLOSED);
        messenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // Should be back to healthy
        assertThat(monitor.isHealthy(), is(true));
    }
}
