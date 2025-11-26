package com.tracelink.dnp.sdk.context.timer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.timer.TimerClient;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.DnpContextImpl;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.vertx.core.Handler;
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

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TimerClientImplTest extends ContextTestHelper {

    private static final long PERIODIC_ID = 1L;
    private static final long TIMER_ID = 2L;
    private ContextLogger childLogger;
    private TimerClient timerClient;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        childLogger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        PowerMockito.when(contextLogger.createChildLogger()).thenReturn(childLogger);

        DnpContextBuilder builder = createBuilder();
        timerClient = new TimerClientImpl(builder.getVertx(), (DnpContextImpl) builder.buildNonRx().blockingGet());

        PowerMockito.doAnswer(inv -> {
            Handler<Long> handler = inv.getArgument(1);
            handler.handle(PERIODIC_ID);
            return PERIODIC_ID;
        }).when(vertx).setPeriodic(anyLong(), any());

        PowerMockito.when(vertx.cancelTimer(anyLong())).thenReturn(true);
    }

    @Test
    public void schedulePeriodicTaskTest() {
        mockVertxTimer(TIMER_ID);

        final String msg = "schedulePeriodicTaskTest";
        long id = timerClient.schedulePeriodicTask(50, ctx -> ctx.log().info(msg));
        assertThat(TimerManager.getTimer(id).get(), is(PERIODIC_ID));
        TestUtils.sleep(100);

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLogger).info(msgCaptor.capture());
        assertThat(msgCaptor.getValue(), is(msg));
    }

    @Test
    public void scheduleTimedPeriodicTaskTest() throws InterruptedException {
        ScheduledExecutorService executorService = Executors.newSingleThreadScheduledExecutor();
        mockVertxTimerForTimedPeriodicTask(executorService, TIMER_ID, PERIODIC_ID);

        final String msg = "scheduleTimedPeriodicTaskTest";
        AtomicLong id = timerClient.schedulePeriodicTask(500, 100, ctx -> ctx.log().info(msg));
        assertThat(TimerManager.getTimer(id.get()).get(), is(TIMER_ID)); // value is initially one-time timer ID which schedules periodic timer

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLogger, Mockito.times(0)).info(msgCaptor.capture());

        // Force scheduled task to run and wait for it to complete
        executorService.shutdown();
        boolean term = executorService.awaitTermination(5, TimeUnit.SECONDS);
        assertThat(term, is(true));

        assertThat(TimerManager.getTimer(id.get()).get(), is(PERIODIC_ID));
        Mockito.verify(childLogger, Mockito.times(2)).info(msgCaptor.capture());
        assertThat(msgCaptor.getValue(), is(msg));
    }

    @Test
    public void timerTest() {
        mockVertxTimer(TIMER_ID);

        final String msg = "timerTest";
        long id = timerClient.timer(50, ctx -> ctx.log().info(msg));
        assertThat(TimerManager.getTimer(id).get(), is(TIMER_ID));
        TestUtils.sleep(100);

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLogger).info(msgCaptor.capture());
        assertThat(msgCaptor.getValue(), is(msg));
    }

    @Test
    public void handlerThrowsExceptionTest() {
        mockVertxTimer(TIMER_ID);

        final String msg = "Expected";
        long id = timerClient.timer(50, ctx -> {
            throw new RuntimeException(msg);
        });
        assertThat(TimerManager.getTimer(id).get(), is(TIMER_ID));
        TestUtils.sleep(100);

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> exCaptor = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(childLogger).error(msgCaptor.capture(), exCaptor.capture());
        assertThat(msgCaptor.getValue(), is("Timer [" + TIMER_ID + "] callback failed"));
        assertThat(exCaptor.getValue().getMessage(), is(msg));
    }

    @Test
    public void removeTimerTest() {
        mockVertxTimer(TIMER_ID);

        final String msg = "timerTest";
        long id = timerClient.timer(50, ctx -> ctx.log().info(msg));
        assertThat(TimerManager.getTimer(id).get(), is(TIMER_ID));
        TestUtils.sleep(100);

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLogger).info(msgCaptor.capture());
        assertThat(msgCaptor.getValue(), is(msg));

        TimerManager.removeTimer(id);
        assertTrue(TimerManager.getTimer(id).isEmpty());

    }

    private DnpContextBuilder createBuilder() {
        return fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX));
    }
}
