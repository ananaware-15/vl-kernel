package com.tracelink.dnp.sdk.context.timer.js;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.utils.TestUtils;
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

import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TimerClientJsTest extends JsTestBase {

    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/timer/timerClientTest.js";

    private ContextLogger childLogger;
    private JsTestEntity jsEntity;
    private ScheduledExecutorService executorService;

    public TimerClientJsTest() {
        super(SCRIPT_LOCATION);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        childLogger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        PowerMockito.when(contextLogger.createChildLogger()).thenReturn(childLogger);

        jsEntity = createEntity();
        executorService = Executors.newSingleThreadScheduledExecutor();
        setupVertxTimerMocks(executorService);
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
                .assertNoErrors();

        // Force scheduled task to run and wait for it to complete
        TestUtils.sleep(100);
        executorService.shutdown();
        boolean term = executorService.awaitTermination(5, TimeUnit.SECONDS);
        assertThat(term, is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLogger, Mockito.times(2)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("Timer callback for " + testName));
        assertThat(msgCaptor.getAllValues().get(1), is("Timer callback logMessage"));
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
                .assertNoErrors();

        // Force scheduled task to run and wait for it to complete
        TestUtils.sleep(100);
        executorService.shutdown();
        boolean term = executorService.awaitTermination(5, TimeUnit.SECONDS);
        assertThat(term, is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLogger, Mockito.times(1)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("Cancel timer " + timerToCancelId.get() + ": true"));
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
