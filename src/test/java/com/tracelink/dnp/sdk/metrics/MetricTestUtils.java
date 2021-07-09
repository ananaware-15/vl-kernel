package com.tracelink.dnp.sdk.metrics;

import com.tracelink.dnp.sdk.context.ModuleContext;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.tuple.Pair;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.reflect.Whitebox;

import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.function.Supplier;
import java.util.function.ToDoubleFunction;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.endsWith;

@SuppressWarnings({"unchecked", "unused"})
public class MetricTestUtils {

    private final DefaultMetricRegistry defaultMetricRegistry;

    /**
     * Initialize mocking for the metrics registry.
     * NOTE: Be sure to add BackendRegistries.class and DefaultMetricRegistry.class to the @PrepareForTest list
     */
    public MetricTestUtils() {
        MeterRegistry.More more = PowerMockito.mock(MeterRegistry.More.class);

        MeterRegistry registry = PowerMockito.mock(MeterRegistry.class);
        PowerMockito.when(registry.more()).thenReturn(more);
        PowerMockito.mockStatic(BackendRegistries.class);
        PowerMockito.when(BackendRegistries.getDefaultNow()).thenReturn(registry);

        defaultMetricRegistry = PowerMockito.mock(DefaultMetricRegistry.class);
        Whitebox.setInternalState(defaultMetricRegistry, "registry", registry);
        PowerMockito.when(defaultMetricRegistry.counter(any(Class.class), anyString())).thenCallRealMethod();
        PowerMockito.when(defaultMetricRegistry.counter(anyString(), anyString())).thenCallRealMethod();
        PowerMockito.when(defaultMetricRegistry.counter(any(Class.class), anyString(), any(), any(ToDoubleFunction.class))).thenCallRealMethod();
        PowerMockito.when(defaultMetricRegistry.counter(any(Class.class), anyString(), any(), any(ToDoubleFunction.class), any(Pair.class))).thenCallRealMethod();
        PowerMockito.when(defaultMetricRegistry.summary(any(Class.class), anyString())).thenCallRealMethod();
        PowerMockito.when(defaultMetricRegistry.timer(any(Class.class), anyString())).thenCallRealMethod();
        PowerMockito.when(defaultMetricRegistry.timer(anyString(), anyString())).thenCallRealMethod();
        PowerMockito.when(defaultMetricRegistry.gauge(any(Class.class), anyString(), any(), any(ToDoubleFunction.class))).thenCallRealMethod();
        PowerMockito.when(defaultMetricRegistry.gauge(any(Class.class), anyString(), any(), any(ToDoubleFunction.class), any(Pair.class))).thenCallRealMethod();
        PowerMockito.when(defaultMetricRegistry.gauge(any(Class.class), anyString(), any(), any(ToDoubleFunction.class), anyList()))
                .thenAnswer(inv -> inv.getArgument(2));
        PowerMockito.when(defaultMetricRegistry.gauge(anyString(), anyString(), any(), any(ToDoubleFunction.class), anyList()))
                .thenAnswer(inv -> inv.getArgument(2));

        PowerMockito.mockStatic(DefaultMetricRegistry.class);
        PowerMockito.when(DefaultMetricRegistry.instance(any(ModuleContext.class))).thenReturn(defaultMetricRegistry);
    }

    public void mockCounters() {
        Counter counter = PowerMockito.mock(Counter.class);
        PowerMockito.when(defaultMetricRegistry.counter(any(Class.class), anyString(), anyList())).thenReturn(counter);
    }

    public void addCounter(Counter counter, String suffix) {
        PowerMockito.when(defaultMetricRegistry.counter(any(Class.class), endsWith(suffix), anyList())).thenReturn(counter);
        PowerMockito.when(defaultMetricRegistry.counter(anyString(), endsWith(suffix), anyList())).thenReturn(counter);
    }

    public void addCounter(Counter counter, Class<?> owningClass, String name) {
        PowerMockito.when(defaultMetricRegistry.counter(owningClass, name, Collections.emptyList())).thenReturn(counter);
    }

    public void addDistributionSummary(DistributionSummary distributionSummary){
        PowerMockito.when(defaultMetricRegistry.summary(anyString(), anyString(), anyList())).thenReturn(distributionSummary);
    }


    public FunctionCounter mockFunctionCounters() {
        FunctionCounter counter = PowerMockito.mock(FunctionCounter.class);
        PowerMockito.when(defaultMetricRegistry.counter(any(Class.class), anyString(), any(), any(ToDoubleFunction.class), anyList())).thenReturn(counter);
        PowerMockito.when(defaultMetricRegistry.counter(anyString(), anyString(), any(), any(ToDoubleFunction.class), anyList())).thenReturn(counter);
        return counter;
    }

    public void mockTimers() throws Exception {
        Timer timer = PowerMockito.mock(Timer.class);
        setupTimer(timer);
        PowerMockito.when(defaultMetricRegistry.timer(any(Class.class), anyString(), anyList())).thenReturn(timer);
    }

    public void addTimer(Timer timer, String suffix) throws Exception {
        setupTimer(timer);
        PowerMockito.when(defaultMetricRegistry.timer(any(Class.class), endsWith(suffix), anyList())).thenReturn(timer);
        PowerMockito.when(defaultMetricRegistry.timer(anyString(), endsWith(suffix), anyList())).thenReturn(timer);
    }

    public void addTimer(Timer timer, Class<?> owningClass, String name) throws Exception {
        setupTimer(timer);
        PowerMockito.when(defaultMetricRegistry.timer(owningClass, name, Collections.emptyList())).thenReturn(timer);
    }

    private void setupTimer(Timer timer) throws Exception {
        PowerMockito.when(timer.record(any(Supplier.class))).thenAnswer(inv -> {
            Supplier<?> supplier = inv.getArgument(0);
            return supplier.get();
        });
        PowerMockito.when(timer.recordCallable(any(Callable.class))).thenAnswer(inv -> {
            Callable<?> callable = inv.getArgument(0);
            return callable.call();
        });
    }
}
