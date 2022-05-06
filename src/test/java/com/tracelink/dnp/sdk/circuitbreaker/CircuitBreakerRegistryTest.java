package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.ResourceCircuitBreakerStateChangeMessage;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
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
public class CircuitBreakerRegistryTest {

    private VerticleMessenger verticleMessenger;
    private ModuleContext moduleContext;
    private CircuitBreakerRegistry registry;
    private ContextLogger logger;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + CircuitBreakerRegistryTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + CircuitBreakerRegistryTest.class.getSimpleName());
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
        registry = new CircuitBreakerRegistry(moduleContext, verticleMessenger);
        ModuleCollection.addItems(moduleContext, registry, verticleMessenger);
    }

    @After
    public void afterEach() {
        ModuleCollection.removeAll(moduleContext);
    }

    @Test
    public void testGetCircuitBreaker() {
        Class<?> targetInterface = TLDBClientRx.class;

        TLCircuitBreaker circuitBreaker = registry.getCircuitBreaker(targetInterface);
        assertThat(circuitBreaker, is(notNullValue()));

        // Call get again, should return the same CB instance
        TLCircuitBreaker cb = registry.getCircuitBreaker(targetInterface);
        assertThat(cb, is(circuitBreaker));
    }

    @Test
    public void testRemoveCircuitBreaker() {
        Class<?> targetInterface = TLDBClientRx.class;

        TLCircuitBreaker circuitBreaker = registry.getCircuitBreaker(targetInterface);
        assertThat(circuitBreaker, is(notNullValue()));

        // Remove the breaker
        registry.removeCircuitBreaker(targetInterface);

        // Get again, should be a new instance
        TLCircuitBreaker cb = registry.getCircuitBreaker(targetInterface);
        assertThat(cb, is(not(circuitBreaker)));
    }

    @Test
    public void testHandleStateTransitionResource() {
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
        AtomicReference<ResourceCircuitBreakerStateChangeMessage> lastMessageData = new AtomicReference<>();
        verticleMessenger.subscribe(VerticleTopic.RESOURCE_CIRCUIT_BREAKER_EVENT, data -> {
            ResourceCircuitBreakerStateChangeMessage changeMessage =
                    ResourceCircuitBreakerStateChangeMessage.fromData(data);
            logger.info("** Received change message for " + changeMessage.getCircuitBreakerName());
            lastMessageData.set(changeMessage);
            return Completable.complete();
        });

        // Register some circuit breakers
        registry.getCircuitBreaker(TLDBClientRx.class);
        registry.getCircuitBreaker(S3ClientRx.class);

        // Transition TLDB breaker to OPEN
        breakers.get(TLDBClientRx.class.getSimpleName()).transitionToOpenState();

        // Check message data
        assertThat(lastMessageData.get(), is(notNullValue()));
        ResourceCircuitBreakerStateChangeMessage changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(TLDBClientRx.class.getSimpleName()));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.CLOSED));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.OPEN));
        assertThat(changeMessage.getCulminationState(), is(CircuitBreaker.State.OPEN));

        // Transition S3 breaker to OPEN
        breakers.get(S3ClientRx.class.getSimpleName()).transitionToOpenState();

        // Check message data
        assertThat(lastMessageData.get(), is(notNullValue()));
        changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(S3ClientRx.class.getSimpleName()));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.CLOSED));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.OPEN));
        assertThat(changeMessage.getCulminationState(), is(CircuitBreaker.State.OPEN));

        // Transition TLDB breaker to HALF_OPEN
        breakers.get(TLDBClientRx.class.getSimpleName()).transitionToHalfOpenState();

        // Check message data
        assertThat(lastMessageData.get(), is(notNullValue()));
        changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(TLDBClientRx.class.getSimpleName()));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.OPEN));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.HALF_OPEN));
        assertThat(changeMessage.getCulminationState(), is(CircuitBreaker.State.OPEN));
        lastMessageData.set(null);
    }
}
