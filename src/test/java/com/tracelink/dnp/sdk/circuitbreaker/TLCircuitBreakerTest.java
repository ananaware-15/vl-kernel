package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ResourceCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.models.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.event.CircuitBreakerEvent;
import io.reactivex.Single;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
public class TLCircuitBreakerTest {

    private static final int minimumNumberOfCalls = 10;
    private static ResourceCircuitBreakerRegistry registry;
    private final List<Class<?>> breakersToRemove = Lists.newArrayList();

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TLCircuitBreakerTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        registry = ResourceCircuitBreakerRegistry.getInstance();
        registry.setConfig(createConfig());
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TLCircuitBreakerTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @After
    public void afterEach() {
        breakersToRemove.forEach(clazz -> registry.removeCircuitBreaker(clazz));
        breakersToRemove.clear();
    }

    @Test
    public void tldbIntegrationTest() {
        final Class<TLDBClient> targetInterface = TLDBClient.class;

        final int runCount = 20;
        AtomicInteger readCount = new AtomicInteger();
        ReadResult readResult = PowerMockito.mock(ReadResult.class);
        PowerMockito.when(readResult.documents()).thenReturn(Lists.newArrayList());
        PowerMockito.when(readResult.pagingInfo()).thenAnswer(inv -> String.valueOf(readCount.get()));

        TLDBClientImpl clientImpl = PowerMockito.mock(TLDBClientImpl.class);
        PowerMockito.when(clientImpl.getOne(anyString(), any(ReadContext.class))).thenAnswer(inv -> {
            if (readCount.getAndIncrement() < minimumNumberOfCalls) {
                return Try.failure(new InternalServerErrorException("Expected"));
            } else {
                return Try.success(readResult);
            }
        });

        TLDBClient client = CircuitBreakerProxy.newProxyInstance(clientImpl, targetInterface);
        assertThat(client, is(notNullValue()));
        breakersToRemove.add(targetInterface);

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
        final Class<TLDBClientRx> targetInterface = TLDBClientRx.class;

        final int runCount = 20;
        AtomicInteger readCount = new AtomicInteger();
        ReadResult readResult = PowerMockito.mock(ReadResult.class);
        PowerMockito.when(readResult.documents()).thenReturn(Lists.newArrayList());
        PowerMockito.when(readResult.pagingInfo()).thenAnswer(inv -> String.valueOf(readCount.get()));

        TLDBClientRxImpl clientImpl = PowerMockito.mock(TLDBClientRxImpl.class);
        PowerMockito.when(clientImpl.getOne(anyString(), any(ReadContext.class))).thenAnswer(inv -> {
            if (readCount.getAndIncrement() < minimumNumberOfCalls) {
                return Single.error(new InternalServerErrorException("Expected"));
            } else {
                return Single.just(readResult);
            }
        });

        TLDBClientRx client = CircuitBreakerProxy.newProxyInstance(clientImpl, targetInterface);
        assertThat(client, is(notNullValue()));
        breakersToRemove.add(targetInterface);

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
            int idx = i;
            client.getOne(key, readContext)
                    .test()
                    .assertError(ex -> {
                        if (idx < minimumNumberOfCalls) {
                            return ex instanceof InternalServerErrorException;
                        } else {
                            return ex instanceof ServiceTemporaryUnavailableException;
                        }
                    });
        }

        // CB should now be open
        assertTrue(circuitBreakerOpen.get());

        // The actual client method should have only been called minimumNumberOfCalls times
        assertThat(readCount.get(), is(minimumNumberOfCalls));

        // Wait a bit for CB to go to HALF_CLOSED state
        TestUtils.sleep(500);

        // Next results should succeed
        for (int i = 0; i < runCount; i++) {
            client.getOne(key, readContext)
                    .test()
                    .assertNoErrors();
        }

        assertFalse(circuitBreakerOpen.get());
    }

    @Test
    public void s3RxIntegrationTest() {
        final Class<S3ClientRx> targetInterface = S3ClientRx.class;

        final int runCount = 20;
        AtomicInteger readCount = new AtomicInteger();

        S3Exception s3Exception = PowerMockito.mock(S3Exception.class);
        PowerMockito.when(s3Exception.isThrottlingException()).thenReturn(true);

        S3ClientRxImpl clientImpl = PowerMockito.mock(S3ClientRxImpl.class);
        PowerMockito.when(clientImpl.doesObjectExist(any(S3TypeEnum.class), anyString())).thenAnswer(inv -> {
            if (readCount.getAndIncrement() < minimumNumberOfCalls) {
                return Single.error(s3Exception);
            } else {
                return Single.just(true);
            }
        });

        S3ClientRx client = CircuitBreakerProxy.newProxyInstance(clientImpl, targetInterface);
        assertThat(client, is(notNullValue()));
        breakersToRemove.add(targetInterface);

        AtomicBoolean circuitBreakerOpen = new AtomicBoolean(false);
        TLCircuitBreaker breaker = registry.getCircuitBreaker(targetInterface);
        assertThat(breaker, is(notNullValue()));
        breaker.getEventPublisher().onStateTransition(event -> {
            if (event.getEventType() == CircuitBreakerEvent.Type.STATE_TRANSITION) {
                circuitBreakerOpen.set(event.getStateTransition().getToState() == CircuitBreaker.State.OPEN);
            }
        });

        // Send 20 requests, all will fail.  Will be S3Exception until the CB opens.
        String key = uuid();
        for (int i = 0; i < runCount; i++) {
            int idx = i;
            client.doesObjectExist(S3TypeEnum.DYNAMIC, key)
                    .test()
                    .assertError(ex -> {
                        if (idx < minimumNumberOfCalls) {
                            return ex instanceof S3Exception;
                        } else {
                            return ex instanceof ServiceTemporaryUnavailableException;
                        }
                    });
        }

        // CB should now be open
        assertTrue(circuitBreakerOpen.get());

        // The actual client method should have only been called minimumNumberOfCalls times
        assertThat(readCount.get(), is(minimumNumberOfCalls));

        // Wait a bit for CB to go to HALF_CLOSED state
        TestUtils.sleep(500);

        // Next results should succeed
        for (int i = 0; i < runCount; i++) {
            client.doesObjectExist(S3TypeEnum.DYNAMIC, key)
                    .test()
                    .assertNoErrors();
        }

        assertFalse(circuitBreakerOpen.get());
    }

    private static TLCircuitBreakerConfig createConfig() {
        return new TLCircuitBreakerConfig()
                .withFailureRateThreshold(10.0F)
                .withMinimumNumberOfCalls(minimumNumberOfCalls)
                .withSlidingWindowSize(minimumNumberOfCalls)
                .withWaitDurationInOpenStateMs(250);
    }
}
