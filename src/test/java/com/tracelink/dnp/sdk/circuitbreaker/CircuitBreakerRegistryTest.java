package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Objects;

import static com.tracelink.dnp.sdk.utils.TestUtils.getCallerMethodName;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({CircuitBreaker.class})
public class CircuitBreakerRegistryTest {

    private ModuleContext moduleContext;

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

    @After
    public void afterEach() {
        if (Objects.nonNull(moduleContext)) {
            CircuitBreakerRegistry.removeInstance(moduleContext);
        }
        moduleContext = null;
    }

    @Test
    public void testGetCircuitBreaker() {
        moduleContext = generateModuleContext();
        Class<?> targetInterface = TLDBClientRx.class;

        CircuitBreakerRegistry registry = CircuitBreakerRegistry.getInstance(moduleContext);
        CircuitBreaker circuitBreaker = registry.getCircuitBreaker(targetInterface);
        assertThat(circuitBreaker, is(notNullValue()));

        // Call get again, should return the same CB instance
        CircuitBreaker cb = registry.getCircuitBreaker(targetInterface);
        assertThat(cb, is(circuitBreaker));
    }

    @Test
    public void testRemoveCircuitBreaker() {
        moduleContext = generateModuleContext();
        Class<?> targetInterface = TLDBClientRx.class;

        CircuitBreakerRegistry registry = CircuitBreakerRegistry.getInstance(moduleContext);
        CircuitBreaker circuitBreaker = registry.getCircuitBreaker(targetInterface);
        assertThat(circuitBreaker, is(notNullValue()));

        // Remove the breaker
        registry.removeCircuitBreaker(targetInterface);

        // Get again, should be a new instance
        CircuitBreaker cb = registry.getCircuitBreaker(targetInterface);
        assertThat(cb, is(not(circuitBreaker)));
    }

    private ModuleContext generateModuleContext() {
        return ModuleContext.builder()
                .withModuleName(getCallerMethodName(2))
                .withModuleType(ModuleType.JAVA.name())
                .withAppName(getClass().getSimpleName())
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .withConfigMap(Maps.newHashMap())
                .build();
    }
}
