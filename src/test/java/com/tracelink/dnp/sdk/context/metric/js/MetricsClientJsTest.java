package com.tracelink.dnp.sdk.context.metric.js;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.mockito.internal.util.reflection.Whitebox;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import java.util.OptionalInt;
import java.util.concurrent.TimeUnit;

import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Meter;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.micrometer.backends.BackendRegistries;

import static org.hamcrest.Matchers.greaterThan;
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
    public void testCounter() {

        String testName = "testCounter";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createGenericEvent(testName)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("count"), is(true));
                    assertThat(res.getDouble("count"),is(0d));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testCounterWithIncrements() {
        double numIncrements = 5;
        String testName = "testCounterWithIncrements";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createCounterEvent(testName, numIncrements)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("count"), is(true));
                    assertThat(res.getDouble("count"),is(numIncrements));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testFunctionalCounter() {
        double numIncrements = 5;
        String testName = "testFunctionalCounter";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createCounterEvent(testName, numIncrements)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("count"), is(true));
                    assertThat(res.getDouble("count"), is(numIncrements));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSummary() {
        String testName = "testSummary";
        int[] intArray = new int[]{1,2,3,4,5,6,7,8,9,10};
        double totalAmount = Arrays.stream(intArray).sum();
        double count = intArray.length;
        double mean = totalAmount / count;
        double max = Arrays.stream(intArray).max().getAsInt();
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createEventWithRecords(testName, intArray)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("count"), is(true));
                    assertThat(res.getDouble("count"), is(count));
                    assertThat(res.containsKey("mean"), is(true));
                    assertThat(res.getDouble("mean"), is(mean));
                    assertThat(res.containsKey("totalAmount"), is(true));
                    assertThat(res.getDouble("totalAmount"), is(totalAmount));
                    assertThat(res.containsKey("max"), is(true));
                    assertThat(res.getDouble("max"), is(max));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testTimer() {
        String testName = "testTimer";
        int[] intArray = new int[]{1,2,3,4,5,6,7,8,9,10};
        double totalTime = Arrays.stream(intArray).sum();
        double count = intArray.length;
        double mean = totalTime / count;
        double max = Arrays.stream(intArray).max().getAsInt();
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createEventWithRecords(testName, intArray)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("count"), is(true));
                    assertThat(res.getDouble("count"), is(count));
                    assertThat(res.containsKey("mean"), is(true));
                    assertThat(res.getDouble("mean"), is(mean));
                    assertThat(res.containsKey("totalTime"), is(true));
                    assertThat(res.getDouble("totalTime"), is(totalTime));
                    assertThat(res.containsKey("max"), is(true));
                    assertThat(res.getDouble("max"), is(max));

                    assertThat(res.containsKey("count2"), is(true));
                    assertThat(res.getDouble("count2"), is(1.0));
                    assertThat(res.containsKey("totalTime2"), is(true));
                    assertThat(res.getDouble("totalTime2"), is(greaterThan(0.0)));
                    assertThat(res.containsKey("mean2"), is(true));
                    assertThat(res.getDouble("mean2"), is(greaterThan(0.0)));
                    assertThat(res.containsKey("max2"), is(true));
                    assertThat(res.getDouble("max2"), is(greaterThan(0.0)));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    private String createGenericEvent(String testName) {
        Map<String, Object> event = Map.of(
                "testName", testName
        );

        return Json.encode(event).orElse("");
    }

    private String createEventWithRecords(String testName, int[] intArray) {
        Map<String, Object> event = Map.of(
                "testName", testName,
                "records" , intArray
        );

        return Json.encode(event).orElse("");
    }

    private String createCounterEvent(String testName, double numIncrements) {
        Map<String, Object> event = Map.of(
                "testName", testName,
                "numIncrements", numIncrements
        );

        return Json.encode(event).orElse("");
    }

}
