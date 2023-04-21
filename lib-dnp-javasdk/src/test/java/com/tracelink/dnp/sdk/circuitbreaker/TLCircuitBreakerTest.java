package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.exception.RedisTimeoutException;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv5.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv5.ResourceCircuitBreakerConfigurationTypeDefinition;
import com.tracelink.dnp.sdk.circuitbreaker.config.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.circuitbreaker.metrics.TLCircuitBreakerMetrics;
import com.tracelink.dnp.sdk.circuitbreaker.metrics.TLSnapshot;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ResourceCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.kafka.TLKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.kafka.TLKafkaProducer;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.redisclient.impl.TLRedisClientNoOpImpl;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerEvent;
import io.micrometer.core.instrument.Measurement;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.kafka.client.producer.RecordMetadata;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.RandomUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.common.KafkaException;
import org.elasticsearch.action.get.MultiGetItemResponse;
import org.elasticsearch.action.get.MultiGetResponse;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;
import software.amazon.awssdk.services.elasticsearch.model.ElasticsearchException;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({VertxUtils.class, Schedulers.class})
public class TLCircuitBreakerTest {

    private static final int runCount = 20;
    private static final int minimumNumberOfCalls = 10;
    private static final long waitDurationInOpenStateMs = 250L;
    private static final long maxWaitDurationInHalfOpenStateMs = 1000L;
    private static ResourceCircuitBreakerRegistry registry;
    private final List<TLCircuitBreaker> breakersToRemove = Lists.newArrayList();
    private MetricRegistry metricRegistry;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TLCircuitBreakerTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        VertxPrometheusOptions vertxPrometheusOptions = new VertxPrometheusOptions().setEnabled(true);

        MicrometerMetricsOptions options = new MicrometerMetricsOptions()
                .setPrometheusOptions(vertxPrometheusOptions)
                .setJvmMetricsEnabled(true)
                .setEnabled(true)
                .setFactory(new VertxMetricsFactoryImpl());

        BackendRegistries.setupBackend(options);

        TestUtils.setupThreading();
        registry = ResourceCircuitBreakerRegistry.getInstance();
        KernelConfigMonitor.notify(createKernelConfig());
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TLCircuitBreakerTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @SuppressWarnings("rawtypes")
    @Before
    public void beforeEach() {
        Vertx vertx = TestUtils.setupVertxMock();
        TestUtils.setupVertxHttpClientSuccess(vertx);

        metricRegistry = PowerMockito.mock(MetricRegistry.class);
        PowerMockito.doAnswer(inv -> inv.getArgument(1))
                .when(metricRegistry).gauge(anyString(), any(), any(), ArgumentMatchers.<Pair>any());

        Timer timer = PowerMockito.mock(Timer.class);
        PowerMockito.doReturn(timer).when(metricRegistry).timer(anyString(), ArgumentMatchers.<Pair>any());
    }

    @After
    public void afterEach() {
        breakersToRemove.forEach(TLCircuitBreaker::close);
        breakersToRemove.clear();
    }

    @Test
    public void testAutoTransition() {
        ContextLogger logger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        TLCircuitBreakerConfig config = new TLCircuitBreakerConfig()
                .withMaxWaitDurationInHalfOpenStateMs(10);

        TLCircuitBreaker breaker = TLCircuitBreaker.builder()
                .withName("testAutoTransition")
                .withType(TLCircuitBreakerType.MODULE_HEALTH)
                .withConfig(config)
                .withLogger(logger)
                .withCloseCallback(ign -> {})
                .withDependsOn(Sets.newHashSet())
                .withMetricRegistry(metricRegistry)
                .build();

        CircuitBreaker circuitBreaker = Whitebox.getInternalState(breaker, CircuitBreaker.class);
        circuitBreaker.transitionToOpenState();
        circuitBreaker.transitionToHalfOpenState();

        TestUtils.sleep(config.getMaxWaitDurationInHalfOpenStateMs() * 2);

        assertThat(circuitBreaker.getState(), is(CircuitBreaker.State.CLOSED));

        {
            // Verify "stuck HALF_OPEN" log
            ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
            ArgumentCaptor<String> nameCaptor = ArgumentCaptor.forClass(String.class);
            ArgumentCaptor<Object> parmCaptor = ArgumentCaptor.forClass(Object.class);
            Mockito.verify(logger, Mockito.times(2)).info(msgCaptor.capture(), nameCaptor.capture(), parmCaptor.capture());

            assertThat(msgCaptor.getValue(), containsString("stuck HALF_OPEN"));
            assertThat(nameCaptor.getValue(), is(breaker.getName()));
            assertThat(parmCaptor.getValue(), is(CircuitBreaker.State.CLOSED));
        }

        {
            // Verify "explicit state transition" log
            ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
            ArgumentCaptor<String> nameCaptor = ArgumentCaptor.forClass(String.class);
            ArgumentCaptor<String> depNameCaptor = ArgumentCaptor.forClass(String.class);
            ArgumentCaptor<Object> parmCaptor = ArgumentCaptor.forClass(Object.class);
            Mockito.verify(logger).info(msgCaptor.capture(), nameCaptor.capture(), depNameCaptor.capture(), parmCaptor.capture());

            assertThat(msgCaptor.getValue(), containsString("explicit state transition"));
            assertThat(nameCaptor.getValue(), is(breaker.getName()));
            assertThat(depNameCaptor.getValue(), is("AutoTransition"));
            assertThat(parmCaptor.getValue(), is(CircuitBreaker.State.CLOSED));
        }
    }

    @Test
    public void testAutoTransitionCancels() {
        ContextLogger logger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        TLCircuitBreakerConfig config = new TLCircuitBreakerConfig()
                .withMaxWaitDurationInHalfOpenStateMs(2000);

        TLCircuitBreaker breaker = TLCircuitBreaker.builder()
                .withName("testAutoTransition")
                .withType(TLCircuitBreakerType.MODULE_HEALTH)
                .withConfig(config)
                .withLogger(logger)
                .withCloseCallback(ign -> {})
                .withDependsOn(Sets.newHashSet())
                .withMetricRegistry(metricRegistry)
                .build();

        CircuitBreaker circuitBreaker = Whitebox.getInternalState(breaker, CircuitBreaker.class);
        circuitBreaker.transitionToOpenState();
        circuitBreaker.transitionToHalfOpenState();
        TestUtils.sleep(100);
        circuitBreaker.transitionToClosedState();

        // Verify "stuck HALF_OPEN" and "explicit state transition" did not log
        Mockito.verify(logger, Mockito.times(1)).info(anyString(), any(), any());
        Mockito.verify(logger, Mockito.times(0)).info(anyString(), any(), any(), any());
    }

    @Test
    public void tldbIntegrationTest() {
        final Class<TLDBClient> targetInterface = TLDBClient.class;

        AtomicInteger readCount = new AtomicInteger();
        ReadResult readResult = PowerMockito.mock(ReadResult.class);
        PowerMockito.when(readResult.documents()).thenReturn(Lists.newArrayList());
        PowerMockito.when(readResult.pagingInfo()).thenAnswer(inv -> String.valueOf(readCount.get()));

        TLDBClientImpl clientImpl = PowerMockito.mock(TLDBClientImpl.class);
        PowerMockito.when(clientImpl.getOne(anyString(), any(ReadContext.class))).thenAnswer(inv -> {
            TestUtils.sleep(RandomUtils.nextInt(1, 5));
            if (readCount.getAndIncrement() < minimumNumberOfCalls) {
                return Try.failure(new InternalServerErrorException("Expected"));
            } else {
                return Try.success(readResult);
            }
        });

        TLDBClient client = CircuitBreakerProxy.newProxyInstance(clientImpl, targetInterface, "wv.tldb");
        assertThat(client, is(notNullValue()));

        TLCircuitBreaker tlCircuitBreaker = getCircuitBreaker(client);
        breakersToRemove.add(tlCircuitBreaker);
        assertThat(tlCircuitBreaker.getDisplayName(), is("tldb"));

        AtomicBoolean circuitBreakerOpen = new AtomicBoolean(false);
        TLCircuitBreaker breaker = registry.getCircuitBreaker(targetInterface);
        assertThat(breaker, is(notNullValue()));
        breaker.getEventPublisher().onStateTransition(event -> {
            if (event.getEventType() == CircuitBreakerEvent.Type.STATE_TRANSITION) {
                circuitBreakerOpen.set(event.getStateTransition().getToState() == CircuitBreaker.State.OPEN);
            }
        });

        // Send 20 requests, all will fail.  Will be InternalServerErrorException until the CB opens.
        String key = uuid();
        ReadContext readContext = ReadContext.builder().build();
        for (int i = 0; i < runCount; i++) {
            Try<ReadResult> getOneTry = client.getOne(key, readContext);
            assertTrue(getOneTry.isFailure());
            if (i < minimumNumberOfCalls) {
                assertThat(getOneTry.getCause(), is(instanceOf(InternalServerErrorException.class)));
            } else {
                assertThat(getOneTry.getCause(), is(instanceOf(ServiceTemporaryUnavailableException.class)));
            }
        }

        // CB should now be open
        assertTrue(circuitBreakerOpen.get());

        // The actual client method should have only been called minimumNumberOfCalls times
        assertThat(readCount.get(), is(minimumNumberOfCalls));

        // Wait a bit for CB to go to HALF_CLOSED state
        TestUtils.sleep(500);

        // Next results should succeed
        for (int i = 0; i < runCount; i++) {
            Try<ReadResult> getOneTry = client.getOne(key, readContext);
            assertTrue(getOneTry.isSuccess());
        }

        assertFalse(circuitBreakerOpen.get());
    }

    @Test
    public void tldbRxIntegrationTest() {
        AtomicInteger readCount = new AtomicInteger();

        ReadResult readResult = PowerMockito.mock(ReadResult.class);
        PowerMockito.when(readResult.documents()).thenReturn(Lists.newArrayList());
        PowerMockito.when(readResult.pagingInfo()).thenAnswer(inv -> String.valueOf(readCount.get()));

        TLDBClientRxImpl clientImpl = PowerMockito.mock(TLDBClientRxImpl.class);
        PowerMockito.when(clientImpl.getOne(anyString(), any(ReadContext.class))).thenAnswer(inv -> {
            TestUtils.sleep(RandomUtils.nextInt(1, 5));
            if (readCount.getAndIncrement() < minimumNumberOfCalls) {
                return Single.error(new InternalServerErrorException("Expected"));
            } else {
                return Single.just(readResult);
            }
        });

        String key = uuid();
        ReadContext readContext = ReadContext.builder().build();
        rxClientTestSingle(clientImpl, TLDBClientRx.class, "tldb", readCount, InternalServerErrorException.class,
                client -> client.getOne(key, readContext));
    }

    @Test
    public void tldbRxNoResponseTest() {
        AtomicInteger readCount = new AtomicInteger();

        ReadResult readResult = PowerMockito.mock(ReadResult.class);
        PowerMockito.when(readResult.documents()).thenReturn(Lists.newArrayList());
        PowerMockito.when(readResult.pagingInfo()).thenAnswer(inv -> String.valueOf(readCount.get()));

        TLDBClientRxImpl clientImpl = PowerMockito.mock(TLDBClientRxImpl.class);
        PowerMockito.when(clientImpl.getOne(anyString(), any(ReadContext.class))).thenAnswer(inv -> {
            TestUtils.sleep(RandomUtils.nextInt(1, 5));
            if (readCount.getAndIncrement() < minimumNumberOfCalls) {
                return Single.error(new InternalServerErrorException("Expected"));
            } else {
                return Single.just(readResult);
            }
        });

        AtomicReference<CircuitBreaker.State> circuitBreakerState = new AtomicReference<>();
        TLDBClientRx client = setupRxClientTest(clientImpl, TLDBClientRx.class, "tldb", circuitBreakerState);

        // Send 20 requests, all will fail.  Will be initialFailureClass until the CB opens.
        String key = uuid();
        ReadContext readContext = ReadContext.builder().build();
        for (int i = 0; i < runCount; i++) {
            int idx = i;
            client.getOne(key, readContext)
                    .test()
                    .assertError(ex -> {
                        if (idx < minimumNumberOfCalls) {
                            return InternalServerErrorException.class.isAssignableFrom(ex.getClass());
                        } else {
                            return ex instanceof ServiceTemporaryUnavailableException;
                        }
                    });
        }

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());

        // CB should now be open
        logger.debug(">>> Expecting state to be OPEN");
        assertThat(circuitBreakerState.get(), is(CircuitBreaker.State.OPEN));

        // The actual client method should have only been called minimumNumberOfCalls times
        assertThat(readCount.get(), is(minimumNumberOfCalls));

        // Wait a bit for CB to go to HALF_OPEN state
        logger.debug(">>> Waiting for state to transition to HALF_OPEN");
        TestUtils.sleep(waitDurationInOpenStateMs * 2);
        logger.debug(">>> Expecting state to be HALF_OPEN");
        assertThat(circuitBreakerState.get(), is(CircuitBreaker.State.HALF_OPEN));

        // Wait a bit more, CB should auto transition to CLOSED state
        logger.debug(">>> Waiting for state to return to CLOSED");
        TestUtils.sleep(maxWaitDurationInHalfOpenStateMs - 100);
        logger.debug(">>> Expecting state to be CLOSED");
        assertThat(circuitBreakerState.get(), is(CircuitBreaker.State.CLOSED));
    }

    @Test
    public void s3RxIntegrationTest() {
        AtomicInteger readCount = new AtomicInteger();

        S3Exception s3Exception = PowerMockito.mock(S3Exception.class);
        PowerMockito.when(s3Exception.isThrottlingException()).thenReturn(true);

        S3ClientRxImpl clientImpl = PowerMockito.mock(S3ClientRxImpl.class);
        PowerMockito.when(clientImpl.getModeledObject(any(S3TypeEnum.class), anyString())).thenAnswer(inv -> {
            if (readCount.getAndIncrement() < minimumNumberOfCalls) {
                return Maybe.error(s3Exception);
            } else {
                return Maybe.just(new JsonObject());
            }
        });

        String key = uuid();
        rxClientTestMaybe(clientImpl, S3ClientRx.class, "s3", readCount, S3Exception.class,
                client -> client.getModeledObject(S3TypeEnum.DYNAMIC, key));
    }

    @Test
    public void elasticsearchRxIntegrationTest() {
        AtomicInteger readCount = new AtomicInteger();

        ElasticsearchException esException = PowerMockito.mock(ElasticsearchException.class);
        PowerMockito.when(esException.isThrottlingException()).thenReturn(true);

        ElasticsearchClientRxImpl clientImpl = PowerMockito.mock(ElasticsearchClientRxImpl.class);
        PowerMockito.when(clientImpl.get(any(ESIndexTypeEnum.class), anyList())).thenAnswer(inv -> {
            TestUtils.sleep(RandomUtils.nextInt(1, 5));
            if (readCount.getAndIncrement() < minimumNumberOfCalls) {
                return Single.error(esException);
            } else {
                MultiGetItemResponse[] responses = {};
                return Single.just(new MultiGetResponse(responses));
            }
        });

        List<String> keys = Collections.singletonList(uuid());
        rxClientTestSingle(clientImpl, ElasticsearchClientRx.class, "elasticsearch", readCount, ElasticsearchException.class,
                client -> client.get(ESIndexTypeEnum.MAT, keys));
    }

    @Test
    public void tlRedisIntegrationTest() {
        AtomicInteger readCount = new AtomicInteger();

        RedisTimeoutException rtException = new RedisTimeoutException("Expected");

        TLRedisClientNoOpImpl clientImpl = PowerMockito.mock(TLRedisClientNoOpImpl.class);
        PowerMockito.when(clientImpl.rxPing(any(ContextLogger.class))).thenAnswer(inv -> {
            TestUtils.sleep(RandomUtils.nextInt(1, 5));
            if (readCount.getAndIncrement() < minimumNumberOfCalls) {
                return Single.error(rtException);
            } else {
                return Single.just("PONG");
            }
        });

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        rxClientTestSingle(clientImpl, TLRedisClient.class, "redis", readCount, RedisTimeoutException.class,
                client -> client.rxPing(logger));
    }

    @Test
    public void tlKafkaProducerIntegrationTest() {
        AtomicInteger readCount = new AtomicInteger();

        KafkaException kafkaException = new KafkaException("Expected");

        MPFKafkaProducer clientImpl = PowerMockito.mock(MPFKafkaProducer.class);
        PowerMockito.when(clientImpl.publishKafkaMessageTransactional(any(KafkaOutboundMessageWrapper.class))).thenAnswer(inv -> {
            TestUtils.sleep(RandomUtils.nextInt(1, 5));
            if (readCount.getAndIncrement() < minimumNumberOfCalls) {
                return Single.error(kafkaException);
            } else {
                return Single.just(new RecordMetadata());
            }
        });

        KafkaOutboundMessageWrapper messageWrapper = new KafkaOutboundMessageWrapper("topic", "json", "test");
        rxClientTestSingle(clientImpl, TLKafkaProducer.class, "kafkaProducer", readCount, KafkaException.class,
                client -> client.publishKafkaMessageTransactional(messageWrapper));
    }

    @Test
    public void tlKafkaConsumerIntegrationTest() {
        AtomicInteger readCount = new AtomicInteger();

        KafkaException kafkaException = new KafkaException("Expected");

        MPFKafkaConsumer clientImpl = PowerMockito.mock(MPFKafkaConsumer.class);
        PowerMockito.when(clientImpl.pauseMessageConsumption()).thenAnswer(inv -> {
            TestUtils.sleep(RandomUtils.nextInt(1, 5));
            if (readCount.getAndIncrement() < minimumNumberOfCalls) {
                return Completable.error(kafkaException);
            } else {
                return Completable.complete();
            }
        });

        rxClientTestCompletable(clientImpl, TLKafkaConsumer.class, "kafkaConsumer", readCount, KafkaException.class,
                TLKafkaConsumer::pauseMessageConsumption);
    }

    private <T> void rxClientTestSingle(T clientImpl,
                                        Class<T> targetInterface,
                                        String displayName,
                                        AtomicInteger readCount,
                                        Class<? extends Throwable> initialFailureClass,
                                        Function<T, Single<?>> clientCallback) {

        AtomicReference<CircuitBreaker.State> circuitBreakerState = new AtomicReference<>();
        T client = setupRxClientTest(clientImpl, targetInterface, displayName, circuitBreakerState);

        TLCircuitBreaker breaker = breakersToRemove.get(0);
        final TLCircuitBreakerMetrics metrics = breaker.getMetrics();
        assertThat(metrics.getTotalsSnapshot().getTotalNumberOfCalls(), is(0L));

        // Send 20 requests, all will fail.  Will be initialFailureClass until the CB opens.
        for (int i = 0; i < runCount; i++) {
            int idx = i;
            clientCallback.apply(client)
                    .test()
                    .assertError(ex -> {
                        if (idx < minimumNumberOfCalls) {
                            return initialFailureClass.isAssignableFrom(ex.getClass());
                        } else {
                            return ex instanceof ServiceTemporaryUnavailableException;
                        }
                    });
        }

        // CB should now be open
        assertThat(circuitBreakerState.get(), is(CircuitBreaker.State.OPEN));

        // Verify metrics - failure rate should be 100%
        assertThat(metrics.getTotalsSnapshot().getTotalNumberOfCalls(), is((long) minimumNumberOfCalls));
        assertThat(metrics.getWindowSnapshot().getFailureRate(), is(100.0));
        assertThat(metrics.getTotalNotPermittedCalls(), is((long) (runCount - minimumNumberOfCalls)));

        // The actual client method should have only been called minimumNumberOfCalls times
        assertThat(readCount.get(), is(minimumNumberOfCalls));

        // Wait a bit for CB to go to HALF_CLOSED state
        TestUtils.sleep(waitDurationInOpenStateMs * 2);

        // Next results should succeed
        for (int i = 0; i < runCount; i++) {
            clientCallback.apply(client)
                    .test()
                    .assertNoErrors();
            assertThat(metrics.getTotalsSnapshot().getNumberOfSuccessfulCalls(), is(i + 1L));
        }

        assertThat(circuitBreakerState.get(), is(not(CircuitBreaker.State.OPEN)));
        Map<String, Double> registryMetrics = getAllMetrics(displayName);
        System.out.printf(">>>> Final metrics [%s] = %s\n",
                breaker.getName(),
                Json.encodePrettily(registryMetrics).orElse("??"));

        // Verify final metrics
        TLSnapshot totalsSnapshot = metrics.getTotalsSnapshot();
        assertThat(totalsSnapshot.getTotalNumberOfCalls(), is((long) readCount.get()));
        assertThat(totalsSnapshot.getNumberOfSuccessfulCalls(), is((long) runCount));
        assertThat(totalsSnapshot.getNumberOfFailedCalls(), is((long) minimumNumberOfCalls));
        assertThat(metrics.getTotalNotPermittedCalls(), is((long) (runCount - minimumNumberOfCalls)));
        // Failures should have all cleared up
        assertThat(metrics.getWindowSnapshot().getFailureRate(), is(0.0));

        // Verify against actual Registry
        String prefix = "opus.runtime.circuitBreaker." + displayName + ".";
        assertThat(registryMetrics.get(prefix + "totalNumberCalls").longValue(), is(totalsSnapshot.getTotalNumberOfCalls()));
        assertThat(registryMetrics.get(prefix + "totalSuccessfulCalls").longValue(), is(totalsSnapshot.getNumberOfSuccessfulCalls()));
        assertThat(registryMetrics.get(prefix + "totalSlowSuccessfulCalls").longValue(), is(totalsSnapshot.getNumberOfSlowSuccessfulCalls()));
        assertThat(registryMetrics.get(prefix + "totalFailedCalls").longValue(), is(totalsSnapshot.getNumberOfFailedCalls()));
        assertThat(registryMetrics.get(prefix + "totalSlowFailedCalls").longValue(), is(totalsSnapshot.getNumberOfSlowFailedCalls()));
        assertThat(registryMetrics.get(prefix + "totalDuration").longValue(), is(totalsSnapshot.getTotalDuration().toMillis()));
        assertThat(registryMetrics.get(prefix + "totalAverageDuration").longValue(), is(totalsSnapshot.getAverageDuration().toMillis()));

        TLSnapshot windowSnapshot = metrics.getWindowSnapshot();
        assertThat(registryMetrics.get(prefix + "windowNumberCalls").longValue(), is(windowSnapshot.getTotalNumberOfCalls()));
        assertThat(registryMetrics.get(prefix + "windowSuccessfulCalls").longValue(), is(windowSnapshot.getNumberOfSuccessfulCalls()));
        assertThat(registryMetrics.get(prefix + "windowSlowSuccessfulCalls").longValue(), is(windowSnapshot.getNumberOfSlowSuccessfulCalls()));
        assertThat(registryMetrics.get(prefix + "windowFailedCalls").longValue(), is(windowSnapshot.getNumberOfFailedCalls()));
        assertThat(registryMetrics.get(prefix + "windowSlowFailedCalls").longValue(), is(windowSnapshot.getNumberOfSlowFailedCalls()));
        assertThat(registryMetrics.get(prefix + "windowDuration").longValue(), is(windowSnapshot.getTotalDuration().toMillis()));
        assertThat(registryMetrics.get(prefix + "windowAverageDuration").longValue(), is(windowSnapshot.getAverageDuration().toMillis()));
    }

    @SuppressWarnings("SameParameterValue")
    private <T> void rxClientTestMaybe(T clientImpl,
                                       Class<T> targetInterface,
                                       String displayName,
                                       AtomicInteger readCount,
                                       Class<? extends Throwable> initialFailureClass,
                                       Function<T, Maybe<?>> clientCallback) {

        AtomicReference<CircuitBreaker.State> circuitBreakerState = new AtomicReference<>();
        T client = setupRxClientTest(clientImpl, targetInterface, displayName, circuitBreakerState);

        // Send 20 requests, all will fail.  Will be initialFailureClass until the CB opens.
        for (int i = 0; i < runCount; i++) {
            int idx = i;
            clientCallback.apply(client)
                    .test()
                    .assertError(ex -> {
                        if (idx < minimumNumberOfCalls) {
                            return initialFailureClass.isAssignableFrom(ex.getClass());
                        } else {
                            return ex instanceof ServiceTemporaryUnavailableException;
                        }
                    });
        }

        // CB should now be open
        assertThat(circuitBreakerState.get(), is(CircuitBreaker.State.OPEN));

        // The actual client method should have only been called minimumNumberOfCalls times
        assertThat(readCount.get(), is(minimumNumberOfCalls));

        // Wait a bit for CB to go to HALF_CLOSED state
        TestUtils.sleep(waitDurationInOpenStateMs * 2);

        // Next results should succeed
        for (int i = 0; i < runCount; i++) {
            clientCallback.apply(client)
                    .test()
                    .assertNoErrors();
        }

        assertThat(circuitBreakerState.get(), is(not(CircuitBreaker.State.OPEN)));
    }

    @SuppressWarnings("SameParameterValue")
    private <T> void rxClientTestCompletable(T clientImpl,
                                             Class<T> targetInterface,
                                             String displayName,
                                             AtomicInteger readCount,
                                             Class<? extends Throwable> initialFailureClass,
                                             Function<T, Completable> clientCallback) {

        AtomicReference<CircuitBreaker.State> circuitBreakerState = new AtomicReference<>();
        T client = setupRxClientTest(clientImpl, targetInterface, displayName, circuitBreakerState);

        // Send 20 requests, all will fail.  Will be initialFailureClass until the CB opens.
        for (int i = 0; i < runCount; i++) {
            int idx = i;
            clientCallback.apply(client)
                    .test()
                    .assertError(ex -> {
                        if (idx < minimumNumberOfCalls) {
                            return initialFailureClass.isAssignableFrom(ex.getClass());
                        } else {
                            return ex instanceof ServiceTemporaryUnavailableException;
                        }
                    });
        }

        // CB should now be open
        assertThat(circuitBreakerState.get(), is(CircuitBreaker.State.OPEN));

        // The actual client method should have only been called minimumNumberOfCalls times
        assertThat(readCount.get(), is(minimumNumberOfCalls));

        // Wait a bit for CB to go to HALF_CLOSED state
        TestUtils.sleep(waitDurationInOpenStateMs * 2);

        // Next results should succeed
        for (int i = 0; i < runCount; i++) {
            clientCallback.apply(client)
                    .test()
                    .assertNoErrors();
        }

        assertThat(circuitBreakerState.get(), is(not(CircuitBreaker.State.OPEN)));
    }

    private <T> T setupRxClientTest(T clientImpl,
                                    Class<T> targetInterface,
                                    String displayName,
                                    AtomicReference<CircuitBreaker.State> circuitBreakerState) {
        T client = CircuitBreakerProxy.newProxyInstance(clientImpl, targetInterface, displayName);
        assertThat(client, is(notNullValue()));

        TLCircuitBreaker tlCircuitBreaker = getCircuitBreaker(client);
        breakersToRemove.add(tlCircuitBreaker);
        assertThat(tlCircuitBreaker.getDisplayName(), is(displayName));

        TLCircuitBreaker breaker = registry.getCircuitBreaker(targetInterface);
        assertThat(breaker, is(notNullValue()));
        breaker.getEventPublisher().onStateTransition(event -> {
            if (event.getEventType() == CircuitBreakerEvent.Type.STATE_TRANSITION) {
                circuitBreakerState.set(event.getStateTransition().getToState());
            }
        });

        return client;
    }

    private static TLCircuitBreaker getCircuitBreaker(Object target) {
        InvocationHandler handler = Proxy.getInvocationHandler(target);
        assertThat(handler, is(notNullValue()));

        return Whitebox.getInternalState(handler, "circuitBreaker", CircuitBreakerProxy.class);
    }

    private static KernelConfigurationSettingsTypeDefinition createKernelConfig() {
        return new KernelConfigurationSettingsTypeDefinition()
                .withTldbCircuitBreaker(createResourceConfig())
                .withOpaCircuitBreaker(createResourceConfig())
                .withRedisCircuitBreaker(createResourceConfig())
                .withS3CircuitBreaker(createResourceConfig())
                .withElasticsearchCircuitBreaker(createResourceConfig())
                .withKafkaCircuitBreaker(createResourceConfig());
    }

    private static ResourceCircuitBreakerConfigurationTypeDefinition createResourceConfig() {
        return new ResourceCircuitBreakerConfigurationTypeDefinition()
                .withFailureRateThreshold(10.0F)
                .withMinimumNumberOfCalls(minimumNumberOfCalls)
                .withSlidingWindowSize(minimumNumberOfCalls)
                .withWaitDurationInOpenStateMs(waitDurationInOpenStateMs)
                .withAdditionalProperty("maxWaitDurationInHalfOpenStateMs", maxWaitDurationInHalfOpenStateMs);
    }

    private static Map<String, Double> getAllMetrics(String resourceName) {
        String meterNamePrefix = "opus.runtime.circuitBreaker." + resourceName;
        return BackendRegistries.getDefaultNow().getMeters().stream()
                .filter(meter -> meter.getId().getName().startsWith(meterNamePrefix))
                .map(meter -> {
                    double meterValue = StreamSupport.stream(meter.measure().spliterator(), false)
                            .filter(m -> m.getStatistic().name().equalsIgnoreCase("value")
                                    || m.getStatistic().name().equalsIgnoreCase("count"))
                            .map(Measurement::getValue)
                            .findFirst()
                            .orElse(-9999.0);

                    return Pair.of(meter.getId().getName(), meterValue);
                })
                .collect(Collectors.toMap(Pair::getLeft, Pair::getRight));
    }
}
