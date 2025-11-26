package com.tracelink.dnp.sdk.circuitbreaker.registry;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.common.pubsub.CommonTopics;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.HandlerCircuitBreakerConfigurationTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.OptOutResourceBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.TLToggleCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.config.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.pubsub.SdkTopics;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.sdk.utils.CountDownLatchHelper;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.VerticleMessengerBuilder;
import com.tracelink.dnp.sdk.utils.VertxHelper;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.internal.CircuitBreakerStateMachine;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.tuple.Pair;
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
import org.powermock.reflect.Whitebox;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({CircuitBreaker.class, Schedulers.class, VertxUtils.class})
public class ModuleCircuitBreakerRegistryTest {

    private static final String CFG_KEY = "circuitBreakers";
    private static final long WAIT_OPEN_DURATION_MS = 500;
    private static final List<String> GAUGES = Arrays.asList(
            "state", "totalFailureRate", "totalSlowCallRate", "totalAverageDuration",
            "windowFailureRate", "windowSlowCallRate", "windowAverageDuration");
    private static final List<String> COUNTERS = Arrays.asList(
            "totalNumberCalls", "totalSuccessfulCalls", "totalSlowSuccessfulCalls",
            "totalFailedCalls", "totalSlowFailedCalls", "totalNotPermittedCalls",
            "windowNumberCalls", "windowSuccessfulCalls", "windowSlowSuccessfulCalls",
            "windowFailedCalls", "windowSlowFailedCalls", "windowDuration");
    private static final List<String> SUMMARIES = Collections.singletonList("open");
    private static final List<String> TIMERS = Arrays.asList("startup", "totalOpen");
    private static final CountDownLatchHelper LATCH_HELPER = new CountDownLatchHelper(1);
    private static Vertx vertx;

    private final List<TLCircuitBreaker> breakersToClose = Lists.newArrayList();
    private ModuleContext moduleContext;
    private VerticleMessenger verticleMessenger;
    private ModuleCircuitBreakerRegistry registry;
    private ContextLogger logger;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + ModuleCircuitBreakerRegistryTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        vertx = VertxHelper.init();
        TestUtils.setupMicrometerMetrics();
    }

    @AfterClass
    public static void afterAll() {
        VertxHelper.close();

        System.out.println("*************************************************************");
        System.out.println("**** End Test " + ModuleCircuitBreakerRegistryTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        LATCH_HELPER.reset();

        TestUtils.setupVertxHttpClientSuccess(vertx);
        logger = UnitTestUtils.createUnitTestLogger(getClass());

        Map<String, Object> configMap = Maps.newHashMap();
        configMap.put(CFG_KEY, Maps.newHashMap());

        var handlerCBOverride = new KernelConfigurationSettingsTypeDefinition()
                .withDefaultHandlerCircuitBreaker(new HandlerCircuitBreakerConfigurationTypeDefinition()
                        .withOptOutResourceBreakers(List.of(OptOutResourceBreaker.S_3)));
        moduleContext = ModuleContext.builder()
                .withModuleName(getClass().getSimpleName())
                .withModuleType(ModuleType.JAVA.name())
                .withAppName("unit-test")
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .withConfigMap(configMap)
                .withKernelConfiguration(handlerCBOverride)
                .build();

        verticleMessenger = VerticleMessengerBuilder.builder()
                .withVertx(vertx)
                .withModuleContext(moduleContext)
                .withSubCompleteCallback(LATCH_HELPER::countDown)
                .build(getClass());
        var metricRegistry = new MetricRegistry(moduleContext);
        registry = new ModuleCircuitBreakerRegistry(moduleContext, metricRegistry, verticleMessenger);
        ModuleCollection.addItems(moduleContext, registry, verticleMessenger);
    }

    @After
    public void afterEach() {
        ResourceCircuitBreakerRegistry.getInstance().unregisterMessenger(verticleMessenger);
        verticleMessenger.close();
        ModuleCollection.removeAll(moduleContext);
        registry.close();
        BackendRegistries.getDefaultNow().clear();
        breakersToClose.forEach(TLCircuitBreaker::close);
        breakersToClose.clear();
    }

    @Test
    public void testGetCircuitBreaker() {
        String topic = "module-qe:get-foo:v1";
        updateConfigForTopics(topic);

        TLCircuitBreaker circuitBreaker = registry.getCircuitBreaker(topic);
        assertThat(circuitBreaker, is(notNullValue()));

        // Call get again, should return the same CB instance
        TLCircuitBreaker cb = registry.getCircuitBreaker(topic);
        assertThat(cb, is(circuitBreaker));

        Optional<TLCircuitBreaker> cbOpt = registry.getCircuitBreakerIfPresent(topic);
        assertThat(cbOpt.isPresent(), is(true));
    }

    @Test
    public void testRemoveCircuitBreaker() {
        String topic = "module-qe:get-foo:v1";
        updateConfigForTopics(topic);

        TLCircuitBreaker circuitBreaker = registry.getCircuitBreaker(topic);
        assertThat(circuitBreaker, is(notNullValue()));

        // Remove the breaker
        circuitBreaker.close();

        // Breaker for topic should no longer be present
        Optional<TLCircuitBreaker> cbOpt = registry.getCircuitBreakerIfPresent(topic);
        assertThat(cbOpt.isPresent(), is(false));

        // Get again, should be a new instance
        TLCircuitBreaker cb = registry.getCircuitBreaker(topic);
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
        verticleMessenger.subscribe(SdkTopics.CIRCUIT_BREAKER_TRANSITION_EVENT, data -> {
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
        String topic1 = "module-qe:get-foo:v1";
        String topic2 = "module-qe:get-foo:v2";
        updateConfigForTopics(topic1, topic2);

        TLCircuitBreaker breaker1 = registry.getCircuitBreaker(topic1);
        registry.getCircuitBreaker(topic2);

        // Transition topic1 breaker to OPEN
        breakers.get(topic1).transitionToOpenState();
        assertTrue(latchHelper.await());

        List<String> failureReasons = breaker1.getFailureReasons();
        assertThat(failureReasons.size(), is(1));
        assertThat(failureReasons.get(0), is(topic1));

        // Check message data
        assertThat(lastMessageData.get(), is(notNullValue()));
        CircuitBreakerTransitionMessage changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(topic1));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.CLOSED));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.OPEN));

        // Transition topic1 breaker to HALF_OPEN
        latchHelper.reset(1);
        breakers.get(topic1).transitionToHalfOpenState();
        assertTrue(latchHelper.await());

        // Check message data
        assertThat(lastMessageData.get(), is(notNullValue()));
        changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(topic1));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.OPEN));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.HALF_OPEN));

        // Transition topic1 breaker to CLOSED
        latchHelper.reset(1);
        breakers.get(topic1).transitionToClosedState();
        assertTrue(latchHelper.await());

        // Verify all metrics were created for both topics
        assertAllGaugesForTopic(topic1);
        assertAllCountersForTopic(topic1);
        assertAllSummariesForTopic(topic1);
        assertAllTimersForTopic(topic1);

        assertAllGaugesForTopic(topic2);
        assertAllCountersForTopic(topic2);
        assertAllSummariesForTopic(topic2);
        assertAllTimersForTopic(topic2);
    }

    @Test
    public void testHandleDependencyTransition() {
        CountDownLatchHelper latchHelper = new CountDownLatchHelper(2);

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
        AtomicReference<CircuitBreakerTransitionMessage> firstMessageData = new AtomicReference<>();
        AtomicReference<CircuitBreakerTransitionMessage> lastMessageData = new AtomicReference<>();
        verticleMessenger.subscribe(SdkTopics.CIRCUIT_BREAKER_TRANSITION_EVENT, data -> {
            CircuitBreakerTransitionMessage changeMessage =
                    CircuitBreakerTransitionMessage.fromData(data);
            logger.info("** Received change message for {} : {} -> {}",
                    changeMessage.getCircuitBreakerName(),
                    changeMessage.getPreviousState().name(),
                    changeMessage.getCurrentState().name());
            firstMessageData.compareAndSet(null, changeMessage);
            lastMessageData.set(changeMessage);
            latchHelper.countDown();
            return Completable.complete();
        });

        // Setup Resource Registry
        var resourceRegistry = ResourceCircuitBreakerRegistry.getInstance();
        resourceRegistry.registerMessenger(verticleMessenger);

        // Register some circuit breakers, both resource and handler
        String resourceBreakerName = TLDBClientRx.class.getName();
        var tldbBreaker = resourceRegistry.getCircuitBreaker(TLDBClientRx.class);
        breakersToClose.add(tldbBreaker);

        String topic = "module-qe:get-foo:v1";
        updateConfigForTopics(topic);
        TLCircuitBreaker handlerBreaker = registry.getCircuitBreaker(topic);

        // Transition TLDB breaker to OPEN
        breakers.get(resourceBreakerName).transitionToOpenState();
        assertTrue(latchHelper.await());

        // Check message data
        assertThat(firstMessageData.get(), is(notNullValue()));
        assertThat(lastMessageData.get(), is(notNullValue()));
        CircuitBreakerTransitionMessage changeMessage = firstMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(TLDBClientRx.class.getName()));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.CLOSED));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.OPEN));

        changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(topic));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.CLOSED));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.OPEN));

        // Check handler breaker state
        assertThat(handlerBreaker.getState(), is(CircuitBreaker.State.OPEN));

        List<String> failureReasons = handlerBreaker.getFailureReasons();
        assertThat(failureReasons.size(), is(1));
        assertThat(failureReasons.get(0), is("tldb"));

        // Transition TLDB breaker to HALF_OPEN
        latchHelper.reset();
        breakers.get(resourceBreakerName).transitionToHalfOpenState();
        assertTrue(latchHelper.await());

        // Check message data
        assertThat(firstMessageData.get(), is(notNullValue()));
        assertThat(lastMessageData.get(), is(notNullValue()));
        changeMessage = firstMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(TLDBClientRx.class.getName()));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.OPEN));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.HALF_OPEN));

        changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(topic));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.OPEN));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.HALF_OPEN));

        // Check handler breaker state again
        assertThat(handlerBreaker.getState(), is(CircuitBreaker.State.HALF_OPEN));

        // Transition breakers to CLOSED
        latchHelper.reset();
        breakers.get(resourceBreakerName).transitionToClosedState();
        breakers.get(topic).transitionToClosedState();
        assertTrue(latchHelper.await());

        // Verify all metrics were created
        assertAllGaugesForTopic(topic);
        assertAllCountersForTopic(topic);
        assertAllSummariesForTopic(topic);
        assertAllTimersForTopic(topic);

        assertAllGaugesForResource("tldb");
        assertAllCountersForResource("tldb");
        assertAllSummariesForResource("tldb");
        assertAllTimersForResource("tldb");
    }

    @Test
    public void testCustomCircuitBreaker() {
        // Configure mocking
        @SuppressWarnings("MismatchedQueryAndUpdateOfCollection")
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
        verticleMessenger.subscribe(SdkTopics.CIRCUIT_BREAKER_TRANSITION_EVENT, data -> {
            CircuitBreakerTransitionMessage changeMessage =
                    CircuitBreakerTransitionMessage.fromData(data);
            logger.info("** Received change message for {} : {} -> {}",
                    changeMessage.getCircuitBreakerName(),
                    changeMessage.getPreviousState().name(),
                    changeMessage.getCurrentState().name());
            lastMessageData.set(changeMessage);
            return Completable.complete();
        });

        // Register some circuit breakers
        String topic1 = "module-qe:get-foo:v1";
        String topic2 = "module-qe:get-foo:v2";
        String topic3 = "module-qe:get-foo:v3";
        updateConfigForTopics(topic1, topic2);

        // Create a topic breaker
        TLCircuitBreaker breaker1 = registry.getCircuitBreaker(topic1);
        assertThat(breaker1, is(notNullValue()));

        // Create a custom breaker
        String customBreakerName = "demo-app.demo-module.demo-build-name.1.2.3.moduleHealthCheck";
        TLToggleCircuitBreaker toggleBreaker = registry.getCustomCircuitBreaker(
                customBreakerName, TLCircuitBreakerType.MODULE_HEALTH, TLToggleCircuitBreaker.class, true);
        assertThat(toggleBreaker, is(notNullValue()));
        assertThat(toggleBreaker.getDisplayName(), is("moduleHealthCheck"));
        assertTrue(CollectionUtils.isEmpty(toggleBreaker.getDependsOn()));

        // Create second topic breaker
        TLCircuitBreaker breaker2 = registry.getCircuitBreaker(topic2);
        assertThat(breaker2, is(notNullValue()));

        // Both topic breakers should depend on the custom breaker
        assertThat(breaker1.getDependsOn().contains(customBreakerName), is(true));
        assertThat(breaker2.getDependsOn().contains(customBreakerName), is(true));

        // Trigger the toggle breaker to open
        toggleBreaker.onError(0, TimeUnit.SECONDS, new InternalServerErrorException("Toggle Off"));
        assertThat(toggleBreaker.getState(), is(CircuitBreaker.State.FORCED_OPEN));
        TestUtils.sleep(100);

        assertThat(breaker1.getState(), is(CircuitBreaker.State.FORCED_OPEN));
        assertThat(breaker2.getState(), is(CircuitBreaker.State.FORCED_OPEN));

        // While open create third topic breaker.  It should initialize open.
        TLCircuitBreaker breaker3 = registry.getCircuitBreaker(topic3);
        assertThat(breaker3, is(notNullValue()));
        assertThat(breaker3.getState(), is(CircuitBreaker.State.FORCED_OPEN));

        // Trigger the toggle breaker to closed
        toggleBreaker.onSuccess(0, TimeUnit.SECONDS);
        TestUtils.sleep(100);

        assertThat(breaker1.getState(), is(CircuitBreaker.State.CLOSED));
        assertThat(breaker2.getState(), is(CircuitBreaker.State.CLOSED));
        assertThat(breaker3.getState(), is(CircuitBreaker.State.CLOSED));
    }

    @Test
    public void testOptOutOfResource() {
        CountDownLatchHelper latchHelper = new CountDownLatchHelper(1);

        // Update kernel config to default opt out of TLDB breaker changes
        HandlerCircuitBreakerConfigurationTypeDefinition handlerConfig =
                new HandlerCircuitBreakerConfigurationTypeDefinition()
                .withOptOutResourceBreakers(List.of(OptOutResourceBreaker.TLDB));

        KernelConfigurationSettingsTypeDefinition kernelConfig = new KernelConfigurationSettingsTypeDefinition()
                .withDefaultHandlerCircuitBreaker(handlerConfig);

        KernelConfigMonitor.notify(kernelConfig);

        // Configure mocking
        Map<String, CircuitBreaker> breakers = Maps.newHashMap();

        PowerMockito.mockStatic(CircuitBreaker.class);
        PowerMockito.when(CircuitBreaker.of(anyString(), any(CircuitBreakerConfig.class))).thenAnswer(inv -> {
            String name = inv.getArgument(0);
            CircuitBreaker breaker = (CircuitBreaker) inv.callRealMethod();
            breakers.put(name, breaker);
            System.out.println("================== creating breaker " + name);
            return breaker;
        });

        // Setup topic subscription
        AtomicReference<CircuitBreakerTransitionMessage> lastMessageData = new AtomicReference<>();
        verticleMessenger.subscribe(SdkTopics.CIRCUIT_BREAKER_TRANSITION_EVENT, data -> {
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

        // Setup Resource Registry
        var resourceRegistry = ResourceCircuitBreakerRegistry.getInstance();
        resourceRegistry.registerMessenger(verticleMessenger);

        // Register some circuit breakers, both resource and handler
        String resourceBreakerName = TLDBClientRx.class.getName();
        var tldbBreaker = resourceRegistry.getCircuitBreaker(TLDBClientRx.class);
        breakersToClose.add(tldbBreaker);

        String topic = "foo:bar:v1";
        TLCircuitBreaker handlerBreaker = registry.getCircuitBreaker(topic);

        // Transition TLDB breaker to OPEN
        breakers.get(resourceBreakerName).transitionToOpenState();
        assertTrue(latchHelper.await());

        // Check message data
        assertThat(lastMessageData.get(), is(notNullValue()));
        CircuitBreakerTransitionMessage changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(TLDBClientRx.class.getName()));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.CLOSED));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.OPEN));

        // Check handler breaker state, should still be closed
        assertThat(handlerBreaker.getState(), is(CircuitBreaker.State.CLOSED));
    }

    @Test
    public void testUpdateKernelConfig() {
        TLCircuitBreakerConfig defaultHandlerConfig =
                TLCircuitBreakerConfig.fromHandlerConfig(new JsonObject());

        // Get circuit breaker, should use the default config
        String topic = "foo:bar:v1";
        TLCircuitBreaker tlCircuitBreaker = registry.getCircuitBreaker(topic);
        CircuitBreaker circuitBreaker = Whitebox.getInternalState(tlCircuitBreaker, CircuitBreaker.class);
        CircuitBreakerConfig circuitBreakerConfig  = Whitebox.getInternalState(circuitBreaker, CircuitBreakerConfig.class, CircuitBreakerStateMachine.class);
        assertThat(circuitBreakerConfig.getMinimumNumberOfCalls(), is(defaultHandlerConfig.getMinimumNumberOfCalls()));

        // Update kernel config
        HandlerCircuitBreakerConfigurationTypeDefinition updatedHandlerConfig =
                new HandlerCircuitBreakerConfigurationTypeDefinition()
                .withMinimumNumberOfCalls(defaultHandlerConfig.getMinimumNumberOfCalls() + 10);

        KernelConfigurationSettingsTypeDefinition kernelConfig = new KernelConfigurationSettingsTypeDefinition()
                .withDefaultHandlerCircuitBreaker(updatedHandlerConfig);

        KernelConfigMonitor.notify(kernelConfig);
        TestUtils.sleep(500);

        // Get circuit breaker again, should have updated config
        tlCircuitBreaker = registry.getCircuitBreaker(topic);
        circuitBreaker = Whitebox.getInternalState(tlCircuitBreaker, CircuitBreaker.class);
        circuitBreakerConfig  = Whitebox.getInternalState(circuitBreaker, CircuitBreakerConfig.class, CircuitBreakerStateMachine.class);
        assertThat(circuitBreakerConfig.getMinimumNumberOfCalls(), is(updatedHandlerConfig.getMinimumNumberOfCalls()));
    }

    private void updateConfigForTopics(String... topicNames) {

        LATCH_HELPER.reset(1);
        var cbConfigMap = Arrays.stream(topicNames).map(topic -> {
            HandlerCircuitBreakerConfigurationTypeDefinition handlerConfig =
                    new HandlerCircuitBreakerConfigurationTypeDefinition()
                            .withFailureRateThreshold(10.0F)
                            .withMinimumNumberOfCalls(1)
                            .withSlidingWindowSize(5)
                            .withWaitDurationInOpenStateMs(WAIT_OPEN_DURATION_MS);

            Map<String, Object> handlerConfigMap =
                    Json.convertValue(handlerConfig, TypeReferences.MAP_STRING_OBJECT).get();

            return Pair.of(topic, handlerConfigMap);
        }).collect(Collectors.toMap(Pair::getLeft, Pair::getRight));

        Map<String, Object> configMap = Maps.newHashMap();
        configMap.put(CFG_KEY, cbConfigMap);

        JsonObject configChangeData = JsonObject.of(configMap);
        verticleMessenger.publish(CommonTopics.APP_CONFIG_CHANGE, configChangeData);
        assertTrue(LATCH_HELPER.await());
    }

    private String getMetricNameForTopic(String topic, String gauge) {
        return String.format("%s.%s.circuitBreaker.%s.%s",
                moduleContext.getApplicationName(),
                moduleContext.getModuleName(),
                topic.replaceAll(":", "_"),
                gauge);
    }

    private String getMetricNameForResource(String resource, String gauge) {
        return String.format("opus.runtime.circuitBreaker.%s.%s", resource, gauge);
    }

    private void assertAllGaugesForTopic(String topic) {
        List<String> names = getAllMetricNames();
        GAUGES.forEach(gauge -> assertThat(names, hasItem(getMetricNameForTopic(topic, gauge))));
    }

    private void assertAllCountersForTopic(String topic) {
        List<String> names = getAllMetricNames();
        COUNTERS.forEach(counter -> assertThat(names, hasItem(getMetricNameForTopic(topic, counter))));
    }

    private void assertAllSummariesForTopic(String topic) {
        List<String> names = getAllMetricNames();
        SUMMARIES.forEach(summary -> assertThat(names, hasItem(getMetricNameForTopic(topic, summary))));
    }

    private void assertAllTimersForTopic(String topic) {
        List<String> names = getAllMetricNames();
        TIMERS.forEach(timer -> assertThat(names, hasItem(getMetricNameForTopic(topic, timer))));
    }

    @SuppressWarnings("SameParameterValue")
    private void assertAllGaugesForResource(String resource) {
        List<String> names = getAllMetricNames();
        GAUGES.forEach(gauge -> assertThat(names, hasItem(getMetricNameForResource(resource, gauge))));
    }

    @SuppressWarnings("SameParameterValue")
    private void assertAllCountersForResource(String resource) {
        List<String> names = getAllMetricNames();
        COUNTERS.forEach(counter -> assertThat(names, hasItem(getMetricNameForResource(resource, counter))));
    }

    @SuppressWarnings("SameParameterValue")
    private void assertAllSummariesForResource(String resource) {
        List<String> names = getAllMetricNames();
        SUMMARIES.forEach(summary -> assertThat(names, hasItem(getMetricNameForResource(resource, summary))));
    }

    @SuppressWarnings("SameParameterValue")
    private void assertAllTimersForResource(String resource) {
        List<String> names = getAllMetricNames();
        TIMERS.forEach(timer -> assertThat(names, hasItem(getMetricNameForResource(resource, timer))));
    }

    private List<String> getAllMetricNames() {
        return BackendRegistries.getDefaultNow().getMeters().stream()
                .map(meter -> meter.getId().getName())
                .collect(Collectors.toList());
    }
}
