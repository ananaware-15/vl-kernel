package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerStateChangeMessage;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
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

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({CircuitBreaker.class, Schedulers.class})
public class HandlerCircuitBreakerRegistryTest {

    private VerticleMessenger verticleMessenger;
    private ModuleContext moduleContext;
    private HandlerCircuitBreakerRegistry registry;
    private ContextLogger logger;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + HandlerCircuitBreakerRegistryTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + HandlerCircuitBreakerRegistryTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        TestUtils.setupThreading();
        logger = UnitTestUtils.createUnitTestLogger(getClass());

        moduleContext = ModuleContext.builder()
                .withModuleName(getClass().getSimpleName())
                .withModuleType(ModuleType.JAVA.name())
                .withAppName(getClass().getName())
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .build();

        verticleMessenger = new VerticleMessenger();
        registry = new HandlerCircuitBreakerRegistry(moduleContext, verticleMessenger);
        ModuleCollection.addItems(moduleContext, registry, verticleMessenger);
    }

    @After
    public void afterEach() {
        ModuleCollection.removeAll(moduleContext);
    }

    @Test
    public void testGetCircuitBreaker() {
        String topic = "module-qe:get-foo:v1";

        TLCircuitBreaker circuitBreaker = registry.getCircuitBreaker(topic);
        assertThat(circuitBreaker, is(notNullValue()));

        // Call get again, should return the same CB instance
        TLCircuitBreaker cb = registry.getCircuitBreaker(topic);
        assertThat(cb, is(circuitBreaker));
    }

    @Test
    public void testRemoveCircuitBreaker() {
        String topic = "module-qe:get-foo:v1";

        TLCircuitBreaker circuitBreaker = registry.getCircuitBreaker(topic);
        assertThat(circuitBreaker, is(notNullValue()));

        // Remove the breaker
        registry.removeCircuitBreaker(topic);

        // Get again, should be a new instance
        TLCircuitBreaker cb = registry.getCircuitBreaker(topic);
        assertThat(cb, is(not(circuitBreaker)));
    }

    @Test
    public void testHandleStateTransition() {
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
        AtomicReference<CircuitBreakerStateChangeMessage> lastMessageData = new AtomicReference<>();
        verticleMessenger.subscribe(VerticleTopic.HANDLER_CIRCUIT_BREAKER_EVENT, data -> {
            CircuitBreakerStateChangeMessage changeMessage =
                    CircuitBreakerStateChangeMessage.fromData(data);
            logger.info("** Received change message for " + changeMessage.getCircuitBreakerName());
            lastMessageData.set(changeMessage);
            return Completable.complete();
        });

        // Register some circuit breakers
        String topic1 = "module-qe:get-foo:v1";
        String topic2 = "module-qe:get-foo:v2";
        registry.getCircuitBreaker(topic1);
        registry.getCircuitBreaker(topic2);

        // Transition topic1 breaker to OPEN
        breakers.get(topic1).transitionToOpenState();

        // Check message data
        assertThat(lastMessageData.get(), is(notNullValue()));
        CircuitBreakerStateChangeMessage changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(topic1));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.CLOSED));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.OPEN));

        // Transition topic1 breaker to HALF_OPEN
        breakers.get(topic1).transitionToHalfOpenState();

        // Check message data
        assertThat(lastMessageData.get(), is(notNullValue()));
        changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(topic1));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.OPEN));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.HALF_OPEN));
    }
}
