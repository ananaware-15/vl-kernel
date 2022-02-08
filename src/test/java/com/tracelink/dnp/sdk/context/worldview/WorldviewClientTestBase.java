package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricsEnum;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.wv.client.exception.WvClientException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.schedulers.Schedulers;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static java.lang.String.format;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyLong;

/**
 * Base class for S3 and ES client unit test classes.
 * Sets up the metrics
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*",
        "javax.management.*", "javax.net.ssl.*", "javax.crypto.*"})
@PrepareForTest({Schedulers.class})
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class WorldviewClientTestBase {

    public static WorldviewMetricRegistry worldviewMetricRegistryMock;

    // metrics
    private static Map<String, Counter> counters;
    private static Map<String, Timer> timers;
    private static Map<String, Double> counterValue;
    private static Map<String, Long> timerValue;
    private static Map<String, Long> errorTagCounters;

    @Before
    public void beforeEach() throws Exception {
        TestUtils.setupThreading();
    }

    @BeforeClass
    public static void before() throws Exception {
        System.out.println("*************************************************************");
        System.out.println(format("**** Begin Test %s", WorldviewClientTestBase.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        TestUtils.setupThreading();
    }

    // initialize worldview metrics registry
    public static void initWorldviewMetricRegistryMock(ModuleContext moduleContext) throws WvClientException {

        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);

        counters = new HashMap<>();
        timers = new HashMap<>();
        counterValue = new HashMap<>();
        timerValue = new HashMap<>();
        errorTagCounters = new HashMap<>();

        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        worldviewMetricRegistryMock = PowerMockito.spy(new WorldviewMetricRegistry(WorldviewClientTestBase.class, moduleContext));

        // mock counters
        PowerMockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_COUNTER";
            return counters.computeIfAbsent(metricName, key -> mockCounter(metricRegistry, metricName));
        }).when(worldviewMetricRegistryMock).getCounter(any(WorldviewMetricsEnum.class));

        PowerMockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_SUCCESS_COUNTER";
            return counters.computeIfAbsent(metricName, key -> mockCounter(metricRegistry, metricName));
        }).when(worldviewMetricRegistryMock).getSuccessCounter(any(WorldviewMetricsEnum.class));

        PowerMockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_FAIL_COUNTER";
            return counters.computeIfAbsent(metricName, key -> mockCounter(metricRegistry, metricName));
        }).when(worldviewMetricRegistryMock).getFailureCounter(any(WorldviewMetricsEnum.class));

        PowerMockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            Throwable ex = inv.getArgument(1);
            String metricName = metricsEnum + "_FAIL_COUNTER";
            String errorTagKey = ex.getClass().getSimpleName() + getErrorCode(ex);
            errorTagCounters.put(errorTagKey, errorTagCounters.getOrDefault(errorTagKey, 0L) + 1);
            return counters.computeIfAbsent(metricName, key -> mockCounter(metricRegistry, metricName));
        }).when(worldviewMetricRegistryMock).getFailureCounter(any(WorldviewMetricsEnum.class), any(Throwable.class));

        // mock timers
        PowerMockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_TIMER";
            return timers.computeIfAbsent(metricName, key -> mockTimer(metricRegistry, metricName));
        }).when(worldviewMetricRegistryMock).getTimer(any(WorldviewMetricsEnum.class));

        PowerMockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_SUCCESS_TIMER";
            return timers.computeIfAbsent(metricName, key -> mockTimer(metricRegistry, metricName));
        }).when(worldviewMetricRegistryMock).getSuccessTimer(any(WorldviewMetricsEnum.class));

        PowerMockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_FAIL_TIMER";
            return timers.computeIfAbsent(metricName, key -> mockTimer(metricRegistry, metricName));
        }).when(worldviewMetricRegistryMock).getFailureTimer(any(WorldviewMetricsEnum.class));

        PowerMockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_FAIL_TIMER";
            return timers.computeIfAbsent(metricName, key -> mockTimer(metricRegistry, metricName));
        }).when(worldviewMetricRegistryMock).getFailureTimer(any(WorldviewMetricsEnum.class), any(Throwable.class));
    }

    public static Counter mockCounter(DefaultMetricRegistry metricRegistry, String metricName) {
        Counter counter = PowerMockito.spy(metricRegistry.counter(WorldviewClientTestBase.class, metricName));
        PowerMockito.doAnswer(inv1 -> {
            double val = inv1.getArgument(0);
            return counterValue.compute(metricName, (key1, value) -> {
                if (value == null) {
                    value = 0D;
                }
                return value + val;
            });
        }).when(counter).increment(anyDouble());
        PowerMockito.doAnswer(inv1 -> {
            double val = counterValue.getOrDefault(metricName, 0.0);
            return val;
        }).when(counter).count();
        return counter;
    }

    public static Timer mockTimer(DefaultMetricRegistry metricRegistry, String metricName) {
        Timer timer = PowerMockito.spy(metricRegistry.timer(WorldviewClientTestBase.class, metricName));
        PowerMockito.doAnswer(inv1 -> {
            long duration = inv1.getArgument(0);
            return timerValue.compute(metricName, (key1, value) -> {
                if (value == null) {
                    value = 0L;
                }
                return value + duration;
            });
        }).when(timer).record(anyLong(), any(TimeUnit.class));
        PowerMockito.doAnswer(inv1 -> timerValue.getOrDefault(metricName, 0L)).when(timer).count();
        return timer;
    }

    public static Triple<Double, Double, Double> getCounterValues(WorldviewMetricsEnum metricsEnum) throws WvClientException {
        double val = worldviewMetricRegistryMock.getCounter(metricsEnum).count();
        double successVal = worldviewMetricRegistryMock.getSuccessCounter(metricsEnum).count();
        double failureVal = worldviewMetricRegistryMock.getFailureCounter(metricsEnum).count();
        return Triple.of(val, successVal, failureVal);
    }

    public static Triple<Long, Long, Long> getTimerValues(WorldviewMetricsEnum metricsEnum) throws WvClientException {
        long val = worldviewMetricRegistryMock.getTimer(metricsEnum).count();
        long successVal = worldviewMetricRegistryMock.getSuccessTimer(metricsEnum).count();
        long failureVal = worldviewMetricRegistryMock.getFailureTimer(metricsEnum).count();
        return Triple.of(val, successVal, failureVal);
    }

    public static long getErrorCounts(Class errorClass, String errorCode) {
        return errorTagCounters.getOrDefault(errorClass.getSimpleName() + errorCode, 0L);
    }

    public static void verifyMetrics(
            WorldviewMetricsEnum metricsEnum, Triple<Double, Double, Double> previousCounterValues,
            Triple<Long, Long, Long> previousTimerValues, double successCount, double errorCount) throws WvClientException {

        Triple<Double, Double, Double> currentCounterValues = getCounterValues(metricsEnum);
        Triple<Long, Long, Long> currentTimerValues = getTimerValues(metricsEnum);

        double previousCounterValue = previousCounterValues.getLeft();
        double previousSuccessCounterValue = previousCounterValues.getMiddle();
        double previousFailureCounterValue = previousCounterValues.getRight();

        double currentCounterValue = currentCounterValues.getLeft();
        double currentSuccessCounterValue = currentCounterValues.getMiddle();
        double currentFailureCounterValue = currentCounterValues.getRight();

        long previousTimerValue = previousTimerValues.getLeft();
        long previousSuccessTimerValue = previousTimerValues.getMiddle();
        long previousFailureTimerValue = previousTimerValues.getRight();

        long currentTimerValue = currentTimerValues.getLeft();
        long currentSuccessTimerValue = currentTimerValues.getMiddle();
        long currentFailureTimerValue = currentTimerValues.getRight();

        assertEquals(String.format("%s: expected:%f, actual:%f", metricsEnum, successCount + errorCount, currentCounterValue - previousCounterValue),
                successCount + errorCount, currentCounterValue - previousCounterValue, 0D);
        assertTrue(currentTimerValue > previousTimerValue);

        if (successCount > 0) {
            assertEquals(String.format("%s: expected:%f, actual:%f", metricsEnum + "_SUCCESS", successCount, currentSuccessCounterValue - previousSuccessCounterValue),
                    successCount, currentSuccessCounterValue - previousSuccessCounterValue, 0D);
            assertTrue(currentSuccessTimerValue > previousSuccessTimerValue);
        }

        if (errorCount > 0) {
            assertEquals(String.format("%s: expected:%f, actual:%f", metricsEnum + "_FAIL", errorCount, currentFailureCounterValue - previousFailureCounterValue),
                    errorCount, currentFailureCounterValue - previousFailureCounterValue, 0D);
            assertTrue(currentFailureTimerValue > previousFailureTimerValue);
        }
    }

    public static void verifyErrorCounts(Class errorClass, String errorCode, long previousCounts, long expectedCounts) {
        long actualCounts = getErrorCounts(errorClass, errorCode) - previousCounts;
        assertEquals(String.format("%s: expected:%d, actual:%d", errorClass.getSimpleName() + "_" + errorCode, expectedCounts, actualCounts), expectedCounts, actualCounts);
    }

    private static String getErrorCode(Throwable ex) {
        if (NotFoundException.class.equals(ex.getClass())) {
            return "404";
        } else if (AccessDeniedException.class.equals(ex.getClass())) {
            return "401";
        } else if (WvClientException.class.equals(ex.getClass())
                || InternalServerErrorException.class.equals(ex.getClass())) {
            return "500";
        } else {
            return "400";
        }
    }

}
