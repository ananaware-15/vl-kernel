package com.tracelink.dnp.sdk.circuitbreaker.registry;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.sdk.utils.CountDownLatchHelper;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.VerticleMessengerBuilder;
import com.tracelink.dnp.sdk.utils.VertxHelper;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({CircuitBreaker.class, Schedulers.class, VertxUtils.class})
public class ResourceCircuitBreakerRegistryTest {

    private static ResourceCircuitBreakerRegistry registry;
    private static Vertx vertx;
    private final List<TLCircuitBreaker> breakersToRemove = Lists.newArrayList();
    private VerticleMessenger verticleMessenger;
    private ContextLogger logger;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + ResourceCircuitBreakerRegistryTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        TestUtils.setupMicrometerMetrics();

        registry = ResourceCircuitBreakerRegistry.getInstance();
        vertx = VertxHelper.init();
    }

    @AfterClass
    public static void afterAll() {
        VertxHelper.close();

        System.out.println("*************************************************************");
        System.out.println("**** End Test " + ResourceCircuitBreakerRegistryTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        TestUtils.setupVertxHttpClientSuccess(vertx);
        logger = UnitTestUtils.createUnitTestLogger(getClass());

        verticleMessenger = VerticleMessengerBuilder.builder().withVertx(vertx).build(getClass());
        registry.registerMessenger(verticleMessenger);
    }

    @After
    public void afterEach() {
        registry.unregisterMessenger(verticleMessenger);
        verticleMessenger.close();
        breakersToRemove.forEach(TLCircuitBreaker::close);
        breakersToRemove.clear();
    }

    @Test
    public void testGetCircuitBreaker() {
        Class<?> targetInterface = TLDBClientRx.class;

        TLCircuitBreaker circuitBreaker = registry.getCircuitBreaker(targetInterface);
        assertThat(circuitBreaker, is(notNullValue()));
        breakersToRemove.add(circuitBreaker);

        // Call get again, should return the same CB instance
        TLCircuitBreaker cb = registry.getCircuitBreaker(targetInterface);
        assertThat(cb, is(circuitBreaker));
    }

    @Test
    public void testRemoveCircuitBreaker() {
        Class<?> targetInterface = TLDBClientRx.class;

        TLCircuitBreaker circuitBreaker = registry.getCircuitBreaker(targetInterface);
        assertThat(circuitBreaker, is(notNullValue()));
        breakersToRemove.add(circuitBreaker);

        // Remove the breaker
        circuitBreaker.close();

        // Get again, should be a new instance
        TLCircuitBreaker cb = registry.getCircuitBreaker(targetInterface);
        assertThat(cb, is(not(circuitBreaker)));
    }

    @Test
    public void testHandleStateTransition() {
        CountDownLatchHelper latchHelper = new CountDownLatchHelper(1);

        // Configure mocking
        Map<String, CircuitBreaker> breakers = Maps.newHashMap();

        PowerMockito.mockStatic(CircuitBreaker.class);
        PowerMockito.when(CircuitBreaker.of(anyString(), any(CircuitBreakerConfig.class))).thenAnswer(inv -> {
            String name = inv.getArgument(0);
            CircuitBreaker breaker = (CircuitBreaker) inv.callRealMethod();
            breakers.put(name, breaker);
            return breaker;
        });

        // Setup topic subscription
        AtomicReference<CircuitBreakerTransitionMessage> lastMessageData = new AtomicReference<>();
        verticleMessenger.subscribe(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, data -> {
            CircuitBreakerTransitionMessage changeMessage =
                    CircuitBreakerTransitionMessage.fromData(data);
            logger.info("** Received change message for {} : {} -> {}",
                    changeMessage.getCircuitBreakerName(),
                    changeMessage.getPreviousState().name(),
                    changeMessage.getCurrentState().name());
            lastMessageData.set(changeMessage);
            latchHelper.countDown();
            return Completable.complete();
        });

        // Register some circuit breakers
        TLCircuitBreaker tldbBreaker = registry.getCircuitBreaker(TLDBClientRx.class);
        TLCircuitBreaker s3Breaker = registry.getCircuitBreaker(S3ClientRx.class);
        breakersToRemove.add(tldbBreaker);
        breakersToRemove.add(s3Breaker);

        // Transition TLDB breaker to OPEN
        breakers.get(TLDBClientRx.class.getName()).transitionToOpenState();
        assertTrue(latchHelper.await());

        // Check message data
        assertThat(lastMessageData.get(), is(notNullValue()));
        CircuitBreakerTransitionMessage changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(TLDBClientRx.class.getName()));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.CLOSED));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.OPEN));

        // Transition S3 breaker to OPEN
        latchHelper.reset();
        breakers.get(S3ClientRx.class.getName()).transitionToOpenState();
        assertTrue(latchHelper.await());

        // Check message data
        assertThat(lastMessageData.get(), is(notNullValue()));
        changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(S3ClientRx.class.getName()));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.CLOSED));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.OPEN));

        // Transition TLDB breaker to HALF_OPEN
        latchHelper.reset();
        breakers.get(TLDBClientRx.class.getName()).transitionToHalfOpenState();
        assertTrue(latchHelper.await());

        // Check message data
        assertThat(lastMessageData.get(), is(notNullValue()));
        changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(TLDBClientRx.class.getName()));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.OPEN));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.HALF_OPEN));
    }
}
