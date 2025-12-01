package com.tracelink.dnp.sdk.circuitbreaker.build;

import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.config.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.exceptions.TLDBServerBusyException;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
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

import java.util.function.Predicate;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Utils.class, CircuitBreaker.class})
public class CircuitBreakerFactoryTest {

    private CircuitBreakerFactory circuitBreakerFactory;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + CircuitBreakerFactoryTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + CircuitBreakerFactoryTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        ModuleContext moduleContext = ModuleContext.builder()
                .withApplicationId(uuid())
                .withAppName(getClass().getName())
                .withManifestId(uuid())
                .withModuleName(getClass().getSimpleName())
                .build();

        MetricRegistry metricRegistry = PowerMockito.mock(MetricRegistry.class);
        circuitBreakerFactory = new CircuitBreakerFactory(moduleContext, metricRegistry);
    }

    @Test
    public void testCreateCircuitBreakerTLDBClient() {
        Class<?> targetInterface = TLDBClientRx.class;
        String breakerName = targetInterface.getName();

        PowerMockito.mockStatic(Utils.class);
        PowerMockito.when(Utils.createStartUpLogger(anyString(), any())).thenAnswer(inv -> {
            String name = inv.getArgument(0);
            assertThat(name, startsWith(getClass().getPackageName()));

            name = name.replace(getClass().getPackageName(), "");
            assertThat(name, is("." + targetInterface.getSimpleName()));

            return UnitTestUtils.createUnitTestLogger(getClass());
        });

        float rateThreshold = 100.0F;
        int numCalls = 1;
        TLCircuitBreakerConfig breakerConfig = new TLCircuitBreakerConfig()
                .withFailureRateThreshold(rateThreshold)
                .withSlowCallRateThreshold(rateThreshold)
                .withMinimumNumberOfCalls(1);
        breakerConfig.getRecordExceptions().add(TLDBServerBusyException.class.getName());

        PowerMockito.mockStatic(CircuitBreaker.class);
        PowerMockito.when(CircuitBreaker.of(anyString(), any(CircuitBreakerConfig.class))).then(inv -> {
            String name = inv.getArgument(0);
            assertThat(name, is(breakerName));

            CircuitBreakerConfig cfg = inv.getArgument(1);
            assertThat(cfg.getFailureRateThreshold(), is(rateThreshold));
            assertThat(cfg.getMinimumNumberOfCalls(), is(numCalls));

            Predicate<Throwable> exceptionPredicate = cfg.getRecordExceptionPredicate();
            assertThat(exceptionPredicate.test(new InternalServerErrorException("")), is(true));
            assertThat(exceptionPredicate.test(new TLDBServerBusyException("")), is(true));
            assertThat(exceptionPredicate.test(new IllegalArgumentException("")), is(false));

            return inv.callRealMethod();
        });

        TLCircuitBreaker breaker = createCircuitBreaker(breakerName, targetInterface, breakerConfig);
        assertThat(breaker, is(notNullValue()));
        assertThat(breaker.getClass(), is(TLDBCircuitBreaker.class));
    }

    @Test
    public void testCreateCircuitBreakerS3Client() {
        Class<?> targetInterface = S3ClientRx.class;
        String breakerName = targetInterface.getName();

        PowerMockito.mockStatic(Utils.class);
        PowerMockito.when(Utils.createStartUpLogger(anyString(), any())).thenAnswer(inv -> {
            String name = inv.getArgument(0);
            assertThat(name, startsWith(getClass().getPackageName()));

            name = name.replace(getClass().getPackageName(), "");
            assertThat(name, is("." + targetInterface.getSimpleName()));

            return UnitTestUtils.createUnitTestLogger(getClass());
        });

        PowerMockito.mockStatic(CircuitBreaker.class);
        PowerMockito.when(CircuitBreaker.of(anyString(), any(CircuitBreakerConfig.class))).then(inv -> {
            String name = inv.getArgument(0);
            assertThat(name, is(breakerName));

            return inv.callRealMethod();
        });

        TLCircuitBreakerConfig breakerConfig = new TLCircuitBreakerConfig();
        TLCircuitBreaker breaker = createCircuitBreaker(breakerName, targetInterface, breakerConfig);
        assertThat(breaker, is(notNullValue()));
        assertThat(breaker.getClass(), is(AWSCircuitBreaker.class));
    }

    @Test
    public void testCreateCircuitBreakerUnknownType() {
        Class<?> targetInterface = WorldviewClientRx.class;
        String breakerName = targetInterface.getName();

        PowerMockito.mockStatic(Utils.class);
        PowerMockito.when(Utils.createStartUpLogger(anyString(), any())).thenAnswer(inv -> {
            String name = inv.getArgument(0);
            assertThat(name, startsWith(getClass().getPackageName()));

            name = name.replace(getClass().getPackageName(), "");
            assertThat(name, is("." + targetInterface.getSimpleName()));

            return UnitTestUtils.createUnitTestLogger(getClass());
        });

        PowerMockito.mockStatic(CircuitBreaker.class);
        PowerMockito.when(CircuitBreaker.of(anyString(), any(CircuitBreakerConfig.class))).then(inv -> {
            String name = inv.getArgument(0);
            assertThat(name, is(breakerName));

            CircuitBreakerConfig cfg = inv.getArgument(1);
            Predicate<Throwable> exceptionPredicate = cfg.getRecordExceptionPredicate();
            assertThat(exceptionPredicate.test(new InternalServerErrorException("")), is(true));
            assertThat(exceptionPredicate.test(new TLDBServerBusyException("")), is(false));
            assertThat(exceptionPredicate.test(new IllegalArgumentException("")), is(false));

            return inv.callRealMethod();
        });

        TLCircuitBreaker breaker = createCircuitBreaker(breakerName, targetInterface);
        assertThat(breaker, is(notNullValue()));
        assertThat(breaker.getClass(), is(TLCircuitBreaker.class));
    }

    private TLCircuitBreaker createCircuitBreaker(String breakerName, Class<?> targetInterface) {
        return createCircuitBreaker(breakerName, targetInterface, new TLCircuitBreakerConfig());
    }

    private TLCircuitBreaker createCircuitBreaker(String breakerName,
                                                  Class<?> targetInterface,
                                                  TLCircuitBreakerConfig config) {
        return circuitBreakerFactory.createCircuitBreaker(
                breakerName, targetInterface, config, TLCircuitBreakerType.RESOURCE, null);
    }
}
