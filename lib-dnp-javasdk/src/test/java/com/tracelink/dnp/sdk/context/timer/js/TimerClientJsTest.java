package com.tracelink.dnp.sdk.context.timer.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TimerClientJsTest extends JsTestBase {

    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/timer/timerClientTest.js";
    private static final long S3_DELAY = 100;

    private ContextLogger childLogger;
    private JsTestEntity jsEntity;

    public TimerClientJsTest() {
        super(SCRIPT_LOCATION);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        Mockito.when(s3ClientRx.doesObjectExist(any(), anyString(), any())).thenAnswer(inv -> {
            TestUtils.sleep(S3_DELAY);
            return Single.just(false);
        });

        childLogger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        PowerMockito.when(contextLogger.createChildLogger()).thenReturn(childLogger);

        jsEntity = createEntity();
    }

    @Test
    public void testSchedulePeriodicTask() throws InterruptedException {
        AtomicLong timerId = new AtomicLong();
        long delay = 50;
        String testName = "testSchedulePeriodicTask";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createEvent(testName, delay)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("timerId"), is(true));
                    assertThat(res.getLong("timerId"), is(not(0L)));
                    return res.getLong("timerId");
                })
                .doOnSuccess(timerId::set)
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Force scheduled task to run and wait for it to complete
        TestUtils.sleep(200);
        timerClientExecutorService.shutdown();
        boolean term = timerClientExecutorService.awaitTermination(5, TimeUnit.SECONDS);
        assertThat(term, is(true));

        dnpContextJs.timer().cancelTimer(timerId.get());

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> valCaptor = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(childLogger, Mockito.atLeast(2)).info(msgCaptor.capture(), valCaptor.capture());
        List<String> msgs = msgCaptor.getAllValues();
        for (int i = 0; i < msgs.size(); i++) {
            assertThat(msgs.get(i), is("Periodic callback count=" + i + " now={}"));
        }

        List<Long> vals = valCaptor.getAllValues().stream().map(Long.class::cast).collect(Collectors.toList());
        for (int i = 1; i < vals.size(); i++) {
            assertThat(vals.get(i - 1), is(lessThan(vals.get(i))));
        }
    }

    @Test
    public void testSchedulePeriodicTask2() throws InterruptedException {
        AtomicLong timerId = new AtomicLong();
        long initialDelay = 10;
        long periodicDelay = 100;
        String testName = "testSchedulePeriodicTask2";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createEvent(testName, initialDelay, periodicDelay)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("timerId"), is(true));
                    assertThat(res.getLong("timerId"), is(not(0L)));
                    return res.getLong("timerId");
                })
                .doOnSuccess(timerId::set)
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Force scheduled task to run and wait for it to complete
        TestUtils.sleep(200);
        timerClientExecutorService.shutdown();
        boolean term = timerClientExecutorService.awaitTermination(5, TimeUnit.SECONDS);
        assertThat(term, is(true));

        dnpContextJs.timer().cancelTimer(timerId.get());

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> valCaptor = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(childLogger, Mockito.atLeast(2)).info(msgCaptor.capture(), valCaptor.capture());
        List<String> msgs = msgCaptor.getAllValues();
        for (int i = 0; i < msgs.size(); i++) {
            assertThat(msgs.get(i), is("Periodic2 callback count=" + i + " now={}"));
        }

        List<Long> vals = valCaptor.getAllValues().stream().map(Long.class::cast).collect(Collectors.toList());
        for (int i = 1; i < vals.size(); i++) {
            assertThat(vals.get(i - 1), is(lessThan(vals.get(i))));
        }
    }

    @Test
    public void testTimer() throws InterruptedException {
        long delay = 10;
        String testName = "testTimer";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createEvent(testName, delay)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("timerId"), is(true));
                    assertThat(res.getLong("timerId"), is(not(0L)));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Force scheduled task to run and wait for it to complete
        TestUtils.sleep(100);
        timerClientExecutorService.shutdown();
        boolean term = timerClientExecutorService.awaitTermination(5, TimeUnit.SECONDS);
        assertThat(term, is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLogger, Mockito.times(2)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("Timer callback for " + testName));
        assertThat(msgCaptor.getAllValues().get(1), is("Timer callback logMessage"));
    }

    @Test
    public void testTimerWithPromise() throws InterruptedException {
        long delay = 10;
        long periodicDelay = 100;
        String testName = "testTimerWithPromise";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createEvent(testName, delay, periodicDelay)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("timerId"), is(true));
                    assertThat(res.getLong("timerId"), is(not(0L)));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Force scheduled task to run and wait for it to complete
        TestUtils.sleep(S3_DELAY * 5);
        timerClientExecutorService.shutdown();
        boolean term = timerClientExecutorService.awaitTermination(5, TimeUnit.SECONDS);
        assertThat(term, is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLogger).info(msgCaptor.capture());
        assertThat(msgCaptor.getValue(), is("Timer callback for " + testName));

        msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLogger, Mockito.times(2)).warn(msgCaptor.capture());
        List<String> msgs = msgCaptor.getAllValues();

        // The first log is "doesObjectExist (${exists}):${diff}"
        String[] parts = msgs.getFirst().split(":");
        assertThat(parts.length, is(2));
        long diff = Long.parseLong(parts[1]);
        assertThat(diff, is(greaterThanOrEqualTo(S3_DELAY)));

        // The second log is "Sleep ${diff}"
        parts = msgs.getLast().split(":");
        assertThat(parts.length, is(2));
        diff = Long.parseLong(parts[1]);
        assertThat(diff, is(greaterThanOrEqualTo(periodicDelay)));
    }

    @Test
    public void testTimerWithInvalidCallback() {
        long delay = 10;
        String testName = "testTimerWithInvalidCallback";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createEvent(testName, delay)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("errors"), is(true));
                    var errors = res.getJsonArray("errors");
                    assertThat(errors.size(), is(1));

                    JsonObject error = errors.getJsonObject(0);
                    assertThat(error.getString("name"), is(IllegalArgumentException.class.getName()));
                    assertThat(error.getString("message"), is(TimerClientJs.BAD_CALLBACK));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testCancelTimer() throws InterruptedException {
        AtomicLong timerToCancelId = new AtomicLong();

        long cancelDelay = 10;
        long logDelay = 100;
        String testName = "testCancelTimer";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createEvent(testName, cancelDelay, logDelay)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("timerToCancelId"), is(true));
                    assertThat(res.containsKey("cancelTimerId"), is(true));
                    assertThat(res.getLong("timerToCancelId"), is(not(0L)));
                    assertThat(res.getLong("cancelTimerId"), is(not(0L)));

                    timerToCancelId.set(res.getLong("timerToCancelId"));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Force scheduled task to run and wait for it to complete
        TestUtils.sleep(100);
        timerClientExecutorService.shutdown();
        boolean term = timerClientExecutorService.awaitTermination(5, TimeUnit.SECONDS);
        assertThat(term, is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLogger, Mockito.times(1)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("Cancel timer " + timerToCancelId.get() + ": true"));
    }

    @Test
    public void testGlobalSetInterval() throws InterruptedException {
        AtomicLong timerId = new AtomicLong();
        long delay = 50;
        String testName = "testGlobalSetInterval";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createEvent(testName, delay)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("timerId"), is(true));
                    assertThat(res.getLong("timerId"), is(not(0L)));
                    return res.getLong("timerId");
                })
                .doOnSuccess(timerId::set)
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Force scheduled task to run and wait for it to complete
        TestUtils.sleep(200);
        timerClientExecutorService.shutdown();
        boolean term = timerClientExecutorService.awaitTermination(5, TimeUnit.SECONDS);
        assertThat(term, is(true));

        dnpContextJs.timer().cancelTimer(timerId.get());

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> valCaptor = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(contextLogger, Mockito.atLeast(2)).info(msgCaptor.capture(), valCaptor.capture());
        var setIntervalMsgs =
                msgCaptor.getAllValues().stream().filter(val -> val.contains("setInterval")).collect(Collectors.toList());
        for (int i = 0; i < setIntervalMsgs.size(); i++) {
            assertThat(setIntervalMsgs.get(i), is("setInterval callback count=" + i + " now={}"));
        }

        List<Long> vals = valCaptor.getAllValues().stream()
                .filter(obj -> obj instanceof Long)
                .map(Long.class::cast)
                .filter(lg -> lg > 100)
                .collect(Collectors.toList());
        for (int i = 1; i < vals.size(); i++) {
            assertThat(vals.get(i - 1), is(lessThan(vals.get(i))));
        }
    }

    @Test
    public void testGlobalSetTimeout() throws InterruptedException {
        long delay = 10;
        String testName = "testGlobalSetTimeout";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createEvent(testName, delay)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("timerId"), is(true));
                    assertThat(res.getLong("timerId"), is(not(0L)));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Force scheduled task to run and wait for it to complete
        TestUtils.sleep(100);
        timerClientExecutorService.shutdown();
        boolean term = timerClientExecutorService.awaitTermination(5, TimeUnit.SECONDS);
        assertThat(term, is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(2)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("setTimeout callback for " + testName));
        assertThat(msgCaptor.getAllValues().get(1), is("Timer callback logMessage"));
    }

    @Test
    public void testGlobalSetImmediate() throws InterruptedException {
        String testName = "testGlobalSetImmediate";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createEvent(testName, 0)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("timerId"), is(true));
                    assertThat(res.getLong("timerId"), is(not(0L)));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Force scheduled task to run and wait for it to complete
        TestUtils.sleep(100);
        timerClientExecutorService.shutdown();
        boolean term = timerClientExecutorService.awaitTermination(5, TimeUnit.SECONDS);
        assertThat(term, is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(1)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("setImmediate callback for " + testName));
    }

    private String createEvent(String testName, long delay) {
        return createEvent(testName, delay, 0);
    }

    private String createEvent(String testName, long initialDelay, long periodicDelay) {
        Map<String, Object> event = Map.of(
                "testName", testName,
                "initialDelay", initialDelay,
                "periodicDelay", periodicDelay
        );

        return Json.encode(event).orElse("");
    }
}
