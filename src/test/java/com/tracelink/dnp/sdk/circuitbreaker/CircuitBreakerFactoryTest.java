package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.exceptions.TLDBServerBusyException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.junit.AfterClass;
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
import java.util.function.Predicate;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@SuppressWarnings("deprecation")
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({CircuitBreaker.class})
public class CircuitBreakerFactoryTest {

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

    @Test
    public void testCreateCircuitBreakerKnownType() {
        Class<?> targetInterface = TLDBClientRx.class;
        String className = targetInterface.getSimpleName();
        float rateThreshold = 100.0F;
        int numCalls = 1;
        Map<String, Object> config = Map.of(
                "circuitBreaker." + className, Map.of(
                        "failureRateThreshold", rateThreshold,
                        "slowCallRateThreshold", rateThreshold,
                        "minimumNumberOfCalls", numCalls));

        PowerMockito.mockStatic(CircuitBreaker.class);
        PowerMockito.when(CircuitBreaker.of(anyString(), any(CircuitBreakerConfig.class))).then(inv -> {
            String name = inv.getArgument(0);
            assertThat(name, is(className));

            CircuitBreakerConfig cfg = inv.getArgument(1);
            assertThat(cfg.getFailureRateThreshold(), is(rateThreshold));
            assertThat(cfg.getMinimumNumberOfCalls(), is(numCalls));

            Predicate<Throwable> exceptionPredicate = cfg.getRecordExceptionPredicate();
            assertThat(exceptionPredicate.test(new InternalServerErrorException("")), is(true));
            assertThat(exceptionPredicate.test(new TLDBServerBusyException("")), is(true));
            assertThat(exceptionPredicate.test(new IllegalArgumentException("")), is(false));

            return inv.callRealMethod();
        });

        ModuleContext moduleContext = ModuleContext.builder().withConfigMap(config).build();
        TLCircuitBreaker breaker = CircuitBreakerFactory.createCircuitBreaker(targetInterface, moduleContext);
        assertThat(breaker, is(notNullValue()));
        assertThat(breaker.getClass(), is(TLDBCircuitBreaker.class));
    }

    @Test
    public void testCreateCircuitBreakerUnknownType() {
        Class<?> targetInterface = WorldviewClientRx.class;
        String className = targetInterface.getSimpleName();

        PowerMockito.mockStatic(CircuitBreaker.class);
        PowerMockito.when(CircuitBreaker.of(anyString(), any(CircuitBreakerConfig.class))).then(inv -> {
            String name = inv.getArgument(0);
            assertThat(name, is(className));

            CircuitBreakerConfig cfg = inv.getArgument(1);
            Predicate<Throwable> exceptionPredicate = cfg.getRecordExceptionPredicate();
            assertThat(exceptionPredicate.test(new InternalServerErrorException("")), is(true));
            assertThat(exceptionPredicate.test(new TLDBServerBusyException("")), is(false));
            assertThat(exceptionPredicate.test(new IllegalArgumentException("")), is(false));

            return inv.callRealMethod();
        });

        ModuleContext moduleContext = ModuleContext.builder().withConfigMap(Map.of()).build();
        TLCircuitBreaker breaker = CircuitBreakerFactory.createCircuitBreaker(targetInterface, moduleContext);
        assertThat(breaker, is(notNullValue()));
        assertThat(breaker.getClass(), is(TLCircuitBreaker.class));
    }

    @Test
    public void testGetConfigKey() {
        Class<?> targetInterface = TLDBClientRx.class;
        String key = CircuitBreakerFactory.getConfigKey(targetInterface);
        assertThat(key, is(not(emptyOrNullString())));
        assertThat(key, containsString(targetInterface.getSimpleName()));
    }
}
