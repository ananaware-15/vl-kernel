package com.tracelink.dnp.sdk.module;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.TLToggleCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.metrics.TLCircuitBreakerMetrics;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ModuleCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;

public class ModuleStartupMonitorTest {

    private static final String APP_NAME = ModuleStartupMonitor.class.getName();
    private static final String MODULE_NAME = ModuleStartupMonitor.class.getSimpleName();
    private static final String BUILD_NAME = "unittest-1.0.0";

    @Test
    public void testDone() {
        TLCircuitBreakerMetrics metrics = Mockito.mock(TLCircuitBreakerMetrics.class);
        TLToggleCircuitBreaker breaker = Mockito.mock(TLToggleCircuitBreaker.class);
        Mockito.when(breaker.getMetrics()).thenReturn(metrics);

        AtomicReference<CircuitBreaker.State> breakerStateRef = new AtomicReference<>();
        Mockito.doAnswer(inv -> {
            breakerStateRef.set(CircuitBreaker.State.FORCED_OPEN);
            return null;
        }).when(breaker).onError(anyLong(), any(), any());
        Mockito.doAnswer(inv -> {
            breakerStateRef.set(CircuitBreaker.State.CLOSED);
            return null;
        }).when(breaker).onSuccess(anyLong(), any());
        Mockito.when(breaker.getState()).thenAnswer(inv -> breakerStateRef.get());

        ModuleCircuitBreakerRegistry registry = Mockito.mock(ModuleCircuitBreakerRegistry.class);
        Mockito.when(registry.getCustomCircuitBreaker(anyString(), any(), any(), anyBoolean())).thenAnswer(inv -> {
            String name = inv.getArgument(0);
            TLCircuitBreakerType breakerType = inv.getArgument(1);

            assertThat(name, is(String.join(".", APP_NAME, MODULE_NAME, BUILD_NAME, "moduleStart")));
            assertThat(breakerType, is(TLCircuitBreakerType.MODULE_START));
            return breaker;
        });

        ModuleStartupMonitor startupMonitor = new ModuleStartupMonitor(genModuleContext(), registry);
        Mockito.verify(breaker).onError(eq(0L), eq(TimeUnit.MILLISECONDS), any());
        assertFalse(startupMonitor.isHealthy());

        // Wait a bit and then signal done
        long sleepTime = 200;
        TestUtils.sleep(sleepTime);
        ContextLogger logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        startupMonitor.done(logger);

        ArgumentCaptor<Long> successTime = ArgumentCaptor.forClass(Long.class);
        Mockito.verify(breaker).onSuccess(successTime.capture(), eq(TimeUnit.MILLISECONDS));
        assertThat(successTime.getValue(), is(greaterThanOrEqualTo(sleepTime)));

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(logger).info(logMsg.capture(), logArg.capture());
        assertThat(logMsg.getValue(), is("Application module onStartup complete, took {} ms"));
        assertThat((Long) logArg.getValue(), is(greaterThanOrEqualTo(sleepTime)));
        assertTrue(startupMonitor.isHealthy());
    }

    private ModuleContext genModuleContext() {
        return ModuleContext.builder()
                .withAppName(APP_NAME)
                .withModuleName(MODULE_NAME)
                .withBuildName(BUILD_NAME)
                .build();
    }
}
