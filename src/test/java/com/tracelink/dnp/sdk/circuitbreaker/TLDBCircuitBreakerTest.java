package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.models.TLCircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
public class TLDBCircuitBreakerTest {

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TLDBCircuitBreakerTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TLDBCircuitBreakerTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Test
    public void testConstruct() {
        TLCircuitBreaker breaker = new TLDBCircuitBreaker("TLDBClientRx", generateConifg());
        assertThat(breaker.getEventPublisher(), is(notNullValue()));
        assertThat(breaker.circuitBreakerOperator(), is(notNullValue()));
        assertThat(breaker.decorateCheckedSupplier(() -> "Hi"), is(notNullValue()));
    }

    private CircuitBreakerConfig generateConifg() {
        return new TLCircuitBreakerConfig()
                .withFailureRateThreshold(10.0f)
                .withMinimumNumberOfCalls(10)
                .withSlidingWindowSize(10)
                .toResilience4jConfigBuilder()
                .recordExceptions(InternalServerErrorException.class)
                .build();

    }
}
