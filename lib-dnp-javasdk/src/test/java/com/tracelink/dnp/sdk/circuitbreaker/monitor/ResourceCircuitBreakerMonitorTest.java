package com.tracelink.dnp.sdk.circuitbreaker.monitor;

import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.sdk.utils.CountDownLatchHelper;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.VerticleMessengerBuilder;
import com.tracelink.dnp.sdk.utils.VertxHelper;
import com.tracelink.dnp.utils.functional.Try;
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
import org.powermock.reflect.Whitebox;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Schedulers.class})
public class ResourceCircuitBreakerMonitorTest {

    private static final CountDownLatchHelper LATCH_HELPER = new CountDownLatchHelper(1);
    private static final String BREAKER_NAME = "TestBreaker";
    private VerticleMessenger verticleMessenger;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + ResourceCircuitBreakerMonitorTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void afterAll() {
        VertxHelper.close();

        System.out.println("*************************************************************");
        System.out.println("**** End Test " + ResourceCircuitBreakerMonitorTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        TestUtils.setupThreading();
        LATCH_HELPER.reset();

        // Reset initialization back to false
        ResourceCircuitBreakerMonitor monitor = ResourceCircuitBreakerMonitor.getInstance();
        AtomicBoolean initialized = Try.of(() -> Whitebox.getInternalState(monitor, AtomicBoolean.class)).get();
        initialized.set(false);

        // Use our own messenger instead of the one created by the monitor
        verticleMessenger = VerticleMessengerBuilder.builder()
                .withSubCompleteCallback(LATCH_HELPER::countDown)
                .build(getClass());
        Try.run(() -> Whitebox.setInternalState(monitor, VerticleMessenger.class, verticleMessenger))
                .orElseThrow(RuntimeException::new);

        // Initialize the singleton
        monitor.init();
    }

    @After
    public void afterEach() {
        verticleMessenger.close();
    }

    @Test
    public void testIsHealthy() {
        ResourceCircuitBreakerMonitor monitor = ResourceCircuitBreakerMonitor.getInstance();

        // Should initialize to healthy
        assertTrue(monitor.isHealthy());

        // Send a breaker open event
        CircuitBreakerTransitionMessage message = generateMessage(CircuitBreaker.State.OPEN);
        verticleMessenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // State should now be unhealthy
        assertFalse(monitor.isHealthy());

        // Transition the breaker to HALF_OPEN
        LATCH_HELPER.reset();
        message = generateMessage(CircuitBreaker.State.HALF_OPEN);
        verticleMessenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // Should be healthy again
        assertTrue(monitor.isHealthy());
    }

    @Test
    public void testGetUnhealthy() {
        ResourceCircuitBreakerMonitor monitor = ResourceCircuitBreakerMonitor.getInstance();

        // Should initialize to emtpy list
        List<String> unhealthy = monitor.getUnhealthy();
        assertThat(unhealthy, is(notNullValue()));
        assertTrue(unhealthy.isEmpty());

        // Send a breaker open event
        CircuitBreakerTransitionMessage message = generateMessage(CircuitBreaker.State.OPEN);
        verticleMessenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // List should contain breaker name
        unhealthy = monitor.getUnhealthy();
        assertThat(unhealthy, is(notNullValue()));
        assertThat(unhealthy.size(), is(1));
        assertThat(unhealthy.get(0), is(BREAKER_NAME));

        // Transition the breaker to HALF_OPEN
        LATCH_HELPER.reset();
        message = generateMessage(CircuitBreaker.State.HALF_OPEN);
        verticleMessenger.publish(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        assertTrue(LATCH_HELPER.await());

        // List should be emtpy again
        unhealthy = monitor.getUnhealthy();
        assertThat(unhealthy, is(notNullValue()));
        assertTrue(unhealthy.isEmpty());
    }

    private CircuitBreakerTransitionMessage generateMessage(CircuitBreaker.State newState) {
        return new CircuitBreakerTransitionMessage(BREAKER_NAME,
                TLCircuitBreakerType.RESOURCE,
                CircuitBreaker.State.DISABLED,
                newState);
    }
}
