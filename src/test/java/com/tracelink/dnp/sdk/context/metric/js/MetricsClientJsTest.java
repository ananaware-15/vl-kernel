package com.tracelink.dnp.sdk.context.metric.js;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;

import java.util.concurrent.TimeUnit;

import io.micrometer.core.instrument.FunctionCounter;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.micrometer.backends.BackendRegistries;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({BackendRegistries.class, DefaultMetricRegistry.class, CounterJs.class})
public class MetricsClientJsTest extends JsTestBase {
    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/metrics/metricsClientTest.js";

    private ContextLogger childLogger;
    private JsTestEntity jsEntity;


    public MetricsClientJsTest() {
        super(SCRIPT_LOCATION);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        childLogger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        PowerMockito.when(contextLogger.createChildLogger()).thenReturn(childLogger);

        jsEntity = createEntity();
    }

    @Test
    public void testCounter() throws InterruptedException {

        String testName = "testCounter";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createGenericEvent(testName)))
                .map(json -> {
                    contextLogger.debug(json);
                    return json;
                })
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("count"), is(true));
                    assertThat(res.getDouble("count"),is(0d));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
        Mockito.verify(handleEventSuccess, Mockito.times(1)).count();
    }

    @Test
    public void testCounterWithIncrements() throws InterruptedException {
        int numIncrements = 5;
        String testName = "testCounterWithIncrements";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createCounterEvent(testName, numIncrements)))
                .map(json -> {
                    contextLogger.debug(json);
                    return json;
                })
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("count"), is(true));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
        Mockito.verify(handleEventSuccess, Mockito.times(1)).count();
        Mockito.verify(handleEventSuccess, Mockito.times(numIncrements)).increment(1.0d);
    }

    @Test
    public void testFunctionalCounter() throws InterruptedException {
        FunctionCounter counter = metricTestUtils.mockFunctionCounters();
        String testName = "testFunctionalCounter";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createGenericEvent(testName)))
                .map(json -> {
                    contextLogger.debug(json);
                    return json;
                })
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("count"), is(true));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
        Mockito.verify(counter, Mockito.times(1)).count();
    }

    @Test
    public void testSummary() throws InterruptedException {
        String testName = "testSummary";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createGenericEvent(testName)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("summary"), is(true));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
        Mockito.verify(distributionSummary, Mockito.times(1)).count();
        Mockito.verify(distributionSummary, Mockito.times(1)).mean();
        Mockito.verify(distributionSummary, Mockito.times(1)).max();
        Mockito.verify(distributionSummary, Mockito.times(1)).totalAmount();
        Mockito.verify(distributionSummary, Mockito.times(1)).record(1.0d);
    }

    @Test
    public void testGauge() throws InterruptedException {
        String testName = "testGauge";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createGenericEvent(testName)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("gauge"), is(true));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testTimer() throws InterruptedException {
        String testName = "testTimer";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createGenericEvent(testName)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("timer"), is(true));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();

        Mockito.verify(handleEventTimer, Mockito.times(1)).count();
        Mockito.verify(handleEventTimer, Mockito.times(1)).totalTime(TimeUnit.MILLISECONDS);
        Mockito.verify(handleEventTimer, Mockito.times(1)).max(TimeUnit.MILLISECONDS);
        Mockito.verify(handleEventTimer, Mockito.times(1)).mean(TimeUnit.MILLISECONDS);
        Mockito.verify(handleEventTimer, Mockito.times(1)).record(10,TimeUnit.MILLISECONDS);
    }

    private String createGenericEvent(String testName) {
        Map<String, Object> event = Map.of(
                "testName", testName
        );

        return Json.encode(event).orElse("");
    }

    private String createCounterEvent(String testName, int numIncrements) {
        Map<String, Object> event = Map.of(
                "testName", testName,
                "numIncrements", numIncrements
        );

        return Json.encode(event).orElse("");
    }

}
