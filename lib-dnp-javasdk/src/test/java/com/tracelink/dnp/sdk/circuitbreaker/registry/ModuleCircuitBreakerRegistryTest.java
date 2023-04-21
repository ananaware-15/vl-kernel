package com.tracelink.dnp.sdk.circuitbreaker.registry;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv5.HandlerCircuitBreakerConfigurationTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv5.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv5.OptOutResourceBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.TLToggleCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.config.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.internal.CircuitBreakerStateMachine;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({BackendRegistries.class, CircuitBreaker.class, Schedulers.class, VertxUtils.class})
public class ModuleCircuitBreakerRegistryTest {

    private static final String CFG_KEY = "circuitBreakers";
    private static final long WAIT_OPEN_DURATION_MS = 200;
    private static final List<String> GAUGES = Arrays.asList(
            "state", "totalFailureRate", "totalSlowCallRate", "totalAverageDuration",
            "windowFailureRate", "windowSlowCallRate", "windowAverageDuration");
    private static final List<String> COUNTERS = Arrays.asList(
            "totalNumberCalls", "totalSuccessfulCalls", "totalSlowSuccessfulCalls",
            "totalFailedCalls", "totalSlowFailedCalls", "totalNotPermittedCalls",
            "windowNumberCalls", "windowSuccessfulCalls", "windowSlowSuccessfulCalls",
            "windowFailedCalls", "windowSlowFailedCalls", "windowDuration");

    private static MeterRegistry resourceMeterRegistry;
    private MeterRegistry meterRegistry;
    private MeterRegistry.More meterRegistryMore;
    private ModuleContext moduleContext;
    private VerticleMessenger verticleMessenger;
    private ModuleCircuitBreakerRegistry registry;
    private ContextLogger logger;

    @SuppressWarnings("ResultOfMethodCallIgnored")
    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + ModuleCircuitBreakerRegistryTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);

        resourceMeterRegistry = PowerMockito.spy(BackendRegistries.getDefaultNow());
        PowerMockito.mockStatic(BackendRegistries.class);
        PowerMockito.when(BackendRegistries.getDefaultNow()).thenReturn(resourceMeterRegistry);

        // Force ResourceCircuitBreakerRegistry to be created so it uses resourceMeterRegistry
        ResourceCircuitBreakerRegistry.getInstance();
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + ModuleCircuitBreakerRegistryTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        meterRegistry = PowerMockito.spy(BackendRegistries.getDefaultNow());
        PowerMockito.mockStatic(BackendRegistries.class);
        PowerMockito.when(BackendRegistries.getDefaultNow()).thenReturn(meterRegistry);

        meterRegistryMore = PowerMockito.spy(meterRegistry.more());
        PowerMockito.when(meterRegistry.more()).thenReturn(meterRegistryMore);

        TestUtils.setupVertxHttpClientSuccess();
        logger = UnitTestUtils.createUnitTestLogger(getClass());

        Map<String, Object> configMap = Maps.newHashMap();
        configMap.put(CFG_KEY, Maps.newHashMap());

        moduleContext = ModuleContext.builder()
                .withModuleName(getClass().getSimpleName())
                .withModuleType(ModuleType.JAVA.name())
                .withAppName("unit-test")
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .withConfigMap(configMap)
                .build();

        verticleMessenger = new VerticleMessenger();
        var metricRegistry = new MetricRegistry(moduleContext);
        registry = new ModuleCircuitBreakerRegistry(moduleContext, metricRegistry, verticleMessenger);
        ModuleCollection.addItems(moduleContext, registry, verticleMessenger);
    }

    @After
    public void afterEach() {
        ResourceCircuitBreakerRegistry.getInstance().unregisterMessenger(verticleMessenger);
        ModuleCollection.removeAll(moduleContext);
        registry.close();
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
    }

    @Test
    public void testRemoveCircuitBreaker() {
        String topic = "module-qe:get-foo:v1";
        updateConfigForTopics(topic);

        TLCircuitBreaker circuitBreaker = registry.getCircuitBreaker(topic);
        assertThat(circuitBreaker, is(notNullValue()));

        // Remove the breaker
        circuitBreaker.close();

        // Get again, should be a new instance
        TLCircuitBreaker cb = registry.getCircuitBreaker(topic);
        assertThat(cb, is(not(circuitBreaker)));
    }

    @SuppressWarnings("unchecked")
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
        AtomicReference<CircuitBreakerTransitionMessage> lastMessageData = new AtomicReference<>();
        verticleMessenger.subscribe(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, data -> {
            CircuitBreakerTransitionMessage changeMessage =
                    CircuitBreakerTransitionMessage.fromData(data);
            logger.info("** Received change message for " + changeMessage.getCircuitBreakerName());
            lastMessageData.set(changeMessage);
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
        breakers.get(topic1).transitionToHalfOpenState();

        // Check message data
        assertThat(lastMessageData.get(), is(notNullValue()));
        changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(topic1));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.OPEN));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.HALF_OPEN));

        // Transition topic1 breaker to CLOSED
        breakers.get(topic1).transitionToClosedState();

        // Check metrics
        ArgumentCaptor<String> nameCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Iterable<Tag>> tagsCaptor = ArgumentCaptor.forClass(Iterable.class);

        // Should be 7 gauges for each topic breaker
        Mockito.verify(meterRegistry, Mockito.times(14)).gauge(nameCaptor.capture(), tagsCaptor.capture(), any(), any());
        List<String> allValues = nameCaptor.getAllValues();
        assertAllGaugesForTopic(allValues, topic1);
        assertAllGaugesForTopic(allValues, topic2);

        // Should be 13 counters for each topic breaker
        Mockito.verify(meterRegistryMore, Mockito.times(26)).counter(nameCaptor.capture(), tagsCaptor.capture(), any(), any());
        assertAllCountersForTopic(nameCaptor.getAllValues(), topic1);
        assertAllCountersForTopic(nameCaptor.getAllValues(), topic2);

        // Should be 1 summary for the topic breaker
        nameCaptor = ArgumentCaptor.forClass(String.class);
        tagsCaptor = ArgumentCaptor.forClass(Iterable.class);
        Mockito.verify(meterRegistry, Mockito.times(2)).summary(nameCaptor.capture(), tagsCaptor.capture());
        assertThat(nameCaptor.getAllValues().get(0), is(getMetricNameForTopic(topic1, "open")));
        assertThat(nameCaptor.getAllValues().get(1), is(getMetricNameForTopic(topic2, "open")));

        // Should be 1 timer created for the topic breaker
        nameCaptor = ArgumentCaptor.forClass(String.class);
        tagsCaptor = ArgumentCaptor.forClass(Iterable.class);
        Mockito.verify(meterRegistry, Mockito.times(4)).timer(nameCaptor.capture(), tagsCaptor.capture());
        assertThat(nameCaptor.getAllValues().get(0), is(getMetricNameForTopic(topic1, "startup")));
        assertThat(nameCaptor.getAllValues().get(1), is(getMetricNameForTopic(topic1, "totalOpen")));
        assertThat(nameCaptor.getAllValues().get(2), is(getMetricNameForTopic(topic2, "startup")));
        assertThat(nameCaptor.getAllValues().get(3), is(getMetricNameForTopic(topic2, "totalOpen")));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testHandleDependencyTransition() {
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
            logger.info("** Received change message for " + changeMessage.getCircuitBreakerName());
            lastMessageData.set(changeMessage);
            return Completable.complete();
        });

        // Setup Resource Registry
        var resourceRegistry = ResourceCircuitBreakerRegistry.getInstance();
        resourceRegistry.registerMessenger(verticleMessenger);

        // Register some circuit breakers, both resource and handler
        String resourceBreakerName = TLDBClientRx.class.getName();
        resourceRegistry.getCircuitBreaker(TLDBClientRx.class);

        String topic = "module-qe:get-foo:v1";
        updateConfigForTopics(topic);
        TLCircuitBreaker handlerBreaker = registry.getCircuitBreaker(topic);

        // Transition TLDB breaker to OPEN
        breakers.get(resourceBreakerName).transitionToOpenState();

        // Check message data
        assertThat(lastMessageData.get(), is(notNullValue()));
        CircuitBreakerTransitionMessage changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(TLDBClientRx.class.getName()));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.CLOSED));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.OPEN));

        // Check handler breaker state
        assertThat(handlerBreaker.getState(), is(CircuitBreaker.State.OPEN));

        List<String> failureReasons = handlerBreaker.getFailureReasons();
        assertThat(failureReasons.size(), is(1));
        assertThat(failureReasons.get(0), is("tldb"));

        // Transition TLDB breaker to HALF_OPEN
        breakers.get(resourceBreakerName).transitionToHalfOpenState();

        // Check message data
        assertThat(lastMessageData.get(), is(notNullValue()));
        changeMessage = lastMessageData.getAndSet(null);
        assertThat(changeMessage.getCircuitBreakerName(), is(TLDBClientRx.class.getName()));
        assertThat(changeMessage.getPreviousState(), is(CircuitBreaker.State.OPEN));
        assertThat(changeMessage.getCurrentState(), is(CircuitBreaker.State.HALF_OPEN));

        // Check handler breaker state, should still be open
        assertThat(handlerBreaker.getState(), is(CircuitBreaker.State.OPEN));

        // Pause and let the circuit breaker time out
        TestUtils.sleep(WAIT_OPEN_DURATION_MS + 50);

        // Check handler breaker state again
        assertThat(handlerBreaker.getState(), is(CircuitBreaker.State.HALF_OPEN));

        // Transition breakers to CLOSED
        breakers.get(resourceBreakerName).transitionToClosedState();
        breakers.get(topic).transitionToClosedState();
        TestUtils.sleep(100);

        // Check metrics
        ArgumentCaptor<String> nameCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Iterable<Tag>> tagsCaptor = ArgumentCaptor.forClass(Iterable.class);

        // Should be 7 gauges for the topic breaker
        Mockito.verify(meterRegistry, Mockito.times(7)).gauge(nameCaptor.capture(), tagsCaptor.capture(), any(), any());
        assertAllGaugesForTopic(nameCaptor.getAllValues(), topic);

        Mockito.verify(meterRegistryMore, Mockito.times(13)).counter(nameCaptor.capture(), tagsCaptor.capture(), any(), any());
        assertAllCountersForTopic(nameCaptor.getAllValues(), topic);

        // Should be 7 gauges for the resource breaker
        nameCaptor = ArgumentCaptor.forClass(String.class);
        tagsCaptor = ArgumentCaptor.forClass(Iterable.class);
        Mockito.verify(resourceMeterRegistry, Mockito.times(7)).gauge(nameCaptor.capture(), tagsCaptor.capture(), any(), any());
        assertAllGaugesForResource(nameCaptor.getAllValues(), "tldb");

        // Should be 1 summary for the topic breaker
        nameCaptor = ArgumentCaptor.forClass(String.class);
        tagsCaptor = ArgumentCaptor.forClass(Iterable.class);
        Mockito.verify(meterRegistry, Mockito.times(1)).summary(nameCaptor.capture(), tagsCaptor.capture());
        assertThat(nameCaptor.getAllValues().get(0), is(getMetricNameForTopic(topic, "open")));

        // Should be 1 summary for the resource breaker
        nameCaptor = ArgumentCaptor.forClass(String.class);
        tagsCaptor = ArgumentCaptor.forClass(Iterable.class);
        Mockito.verify(resourceMeterRegistry, Mockito.times(1)).summary(nameCaptor.capture(), tagsCaptor.capture());
        assertThat(nameCaptor.getAllValues().get(0), is( "opus.runtime.circuitBreaker.tldb.open"));

        // Should be 1 timer created for the topic breaker
        nameCaptor = ArgumentCaptor.forClass(String.class);
        tagsCaptor = ArgumentCaptor.forClass(Iterable.class);
        Mockito.verify(meterRegistry, Mockito.times(2)).timer(nameCaptor.capture(), tagsCaptor.capture());
        assertThat(nameCaptor.getAllValues().get(0), is(getMetricNameForTopic(topic, "startup")));
        assertThat(nameCaptor.getAllValues().get(1), is(getMetricNameForTopic(topic, "totalOpen")));

        // Should be 1 timer created for the resource breaker
        nameCaptor = ArgumentCaptor.forClass(String.class);
        tagsCaptor = ArgumentCaptor.forClass(Iterable.class);
        Mockito.verify(resourceMeterRegistry, Mockito.times(2)).timer(nameCaptor.capture(), tagsCaptor.capture());
        assertThat(nameCaptor.getAllValues().get(0), is("opus.runtime.circuitBreaker.tldb.startup"));
        assertThat(nameCaptor.getAllValues().get(1), is("opus.runtime.circuitBreaker.tldb.totalOpen"));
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
        verticleMessenger.subscribe(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, data -> {
            CircuitBreakerTransitionMessage changeMessage =
                    CircuitBreakerTransitionMessage.fromData(data);
            logger.info("** Received change message for " + changeMessage.getCircuitBreakerName());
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
            return breaker;
        });

        // Setup topic subscription
        AtomicReference<CircuitBreakerTransitionMessage> lastMessageData = new AtomicReference<>();
        verticleMessenger.subscribe(VerticleTopic.CIRCUIT_BREAKER_TRANSITION_EVENT, data -> {
            CircuitBreakerTransitionMessage changeMessage =
                    CircuitBreakerTransitionMessage.fromData(data);
            logger.info("** Received change message for " + changeMessage.getCircuitBreakerName());
            lastMessageData.set(changeMessage);
            return Completable.complete();
        });

        // Setup Resource Registry
        var resourceRegistry = ResourceCircuitBreakerRegistry.getInstance();
        resourceRegistry.registerMessenger(verticleMessenger);

        // Register some circuit breakers, both resource and handler
        String resourceBreakerName = TLDBClientRx.class.getName();
        resourceRegistry.getCircuitBreaker(TLDBClientRx.class);

        String topic = "foo:bar:v1";
        TLCircuitBreaker handlerBreaker = registry.getCircuitBreaker(topic);

        // Transition TLDB breaker to OPEN
        breakers.get(resourceBreakerName).transitionToOpenState();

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

        // Get circuit breaker again, should have updated config
        tlCircuitBreaker = registry.getCircuitBreaker(topic);
        circuitBreaker = Whitebox.getInternalState(tlCircuitBreaker, CircuitBreaker.class);
        circuitBreakerConfig  = Whitebox.getInternalState(circuitBreaker, CircuitBreakerConfig.class, CircuitBreakerStateMachine.class);
        assertThat(circuitBreakerConfig.getMinimumNumberOfCalls(), is(updatedHandlerConfig.getMinimumNumberOfCalls()));
    }

    private void updateConfigForTopics(String... topicNames) {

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
        verticleMessenger.publish(VerticleTopic.APP_CONFIG_CHANGE, configChangeData);
    }

    private String getMetricNameForTopic(String topic, String gauge) {
        return String.format("%s.%s.circuitBreaker.%s.%s",
                moduleContext.getAppName(),
                moduleContext.getModuleName(),
                topic.replaceAll(":", "_"),
                gauge);
    }

    private String getMetricNameForResource(String resource, String gauge) {
        return String.format("opus.runtime.circuitBreaker.%s.%s", resource, gauge);
    }

    private void assertAllGaugesForTopic(List<String> allValues, String topic) {
        GAUGES.forEach(gauge -> assertThat(allValues, hasItem(getMetricNameForTopic(topic, gauge))));
    }

    @SuppressWarnings("SameParameterValue")
    private void assertAllGaugesForResource(List<String> allValues, String resource) {
        GAUGES.forEach(gauge -> assertThat(allValues, hasItem(getMetricNameForResource(resource, gauge))));
    }

    private void assertAllCountersForTopic(List<String> allValues, String topic) {
        COUNTERS.forEach(counter -> assertThat(allValues, hasItem(getMetricNameForTopic(topic, counter))));
    }

    @SuppressWarnings("SameParameterValue")
    private void assertAllCountersForResource(List<String> allValues, String resource) {
        COUNTERS.forEach(counter -> assertThat(allValues, hasItem(getMetricNameForResource(resource, counter))));
    }
}
