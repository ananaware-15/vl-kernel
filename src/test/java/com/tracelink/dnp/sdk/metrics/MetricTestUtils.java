package com.tracelink.dnp.sdk.metrics;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.backends.BackendRegistries;

import org.apache.commons.lang3.tuple.Pair;
import org.mockito.ArgumentMatchers;
import org.powermock.api.mockito.PowerMockito;

import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.powermock.api.mockito.PowerMockito.doReturn;

public class MetricTestUtils {

    private static final Map<Integer, DefaultMetricRegistry> registries = Maps.newHashMap();
    private static final Map<String, Counter> counters = Maps.newHashMap();
    private static final Map<String, Timer> timers = Maps.newHashMap();
    private static final Map<String, DistributionSummary> summaries = Maps.newHashMap();

    /**
     * Setup registry mocking.  Be sure that DefaultMetricRegistry.class is prepared for test.
     * <code>@PrepareForTest(DefaultMetricRegistry.class)</code>
     */
    public static void setupRegistry() {
        MicrometerMetricsOptions micrometerMetricsOptions = new MicrometerMetricsOptions()
                .setPrometheusOptions(new VertxPrometheusOptions().setEnabled(true))
                .setEnabled(true);
        BackendRegistries.setupBackend(micrometerMetricsOptions);

        PowerMockito.mockStatic(DefaultMetricRegistry.class);
        PowerMockito.when(DefaultMetricRegistry.instance(any(ModuleContext.class))).thenAnswer(inv -> {
            ModuleContext context = inv.getArgument(0);
            return registries.computeIfAbsent(context.moduleHash(),
                    hash -> Try.of(inv::callRealMethod)
                            .map(DefaultMetricRegistry.class::cast)
                            .map(PowerMockito::spy)
                            .getOrElseGet(ex -> null));
        });
    }

    public static Counter setupCounter(DefaultMetricRegistry registry, String owningClass, String metricName) {
        PowerMockito.when(registry.counter(owningClass, metricName))
                .thenAnswer(inv -> counters.computeIfAbsent(owningClass + metricName,
                        name -> Try.of(inv::callRealMethod)
                                .map(Counter.class::cast)
                                .map(PowerMockito::spy)
                                .getOrElseGet(ex -> null)));

        return registry.counter(owningClass, metricName);
    }

    public static Counter setupCounter(DefaultMetricRegistry registry, Class<?> owningClass, String metricName) {
        PowerMockito.when(registry.counter(owningClass, metricName))
                .thenAnswer(inv -> counters.computeIfAbsent(owningClass + metricName,
                        name -> Try.of(inv::callRealMethod)
                                .map(Counter.class::cast)
                                .map(PowerMockito::spy)
                                .getOrElseGet(ex -> null)));

        return registry.counter(owningClass, metricName);
    }

    public static Timer setupTimer(DefaultMetricRegistry registry, String owningClass, String metricName) {
        PowerMockito.when(registry.timer(owningClass, metricName))
                .thenAnswer(inv -> timers.computeIfAbsent(owningClass + metricName,
                        name -> Try.of(inv::callRealMethod)
                                .map(Timer.class::cast)
                                .map(PowerMockito::spy)
                                .getOrElseGet(ex -> null)));

        return registry.timer(owningClass, metricName);
    }

    public static DistributionSummary setupDistributionSummary(DefaultMetricRegistry registry, Class owningClass, String metricName) {
        PowerMockito.when(registry.summary(owningClass, metricName))
                .thenAnswer(inv -> summaries.computeIfAbsent(owningClass + metricName,
                        name -> Try.of(inv::callRealMethod)
                                .map(DistributionSummary.class::cast)
                                .map(PowerMockito::spy)
                                .getOrElseGet(ex -> null)));

        return registry.summary(owningClass, metricName);
    }
    
}
