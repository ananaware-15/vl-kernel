package com.tracelink.dnp.sdk.context.timer;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.timer.TimerClient;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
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

import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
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

        childLogger = PowerMockito.mock(ContextLogger.class);
        PowerMockito.when(contextLogger.createChildLogger()).thenReturn(childLogger);

        DnpContextBuilder builder = createBuilder();
        timerClient = new TimerClientImpl(builder);

        PowerMockito.when(vertx.setPeriodic(anyLong(), any())).thenAnswer(inv -> {
            Handler<Long> handler = inv.getArgument(1);
            handler.handle(PERIODIC_ID);
            return PERIODIC_ID;
        });

        PowerMockito.when(vertx.cancelTimer(anyLong())).thenReturn(true);
    }

    private void mockVertxTimer() {
        PowerMockito.when(vertx.setTimer(anyLong(), any())).thenAnswer(inv -> {
            Handler<Long> handler = inv.getArgument(1);
            handler.handle(TIMER_ID);
            return TIMER_ID;
        });
    }

    private void mockVertxTimerForTimedPeriodicTask() {
        PowerMockito.when(vertx.setTimer(anyLong(), any())).thenAnswer(inv -> {
            ScheduledExecutorService executorService = Executors.newSingleThreadScheduledExecutor();
            Handler<Long> handler = inv.getArgument(1);
            // Schedule the mocked setPeriodic() execution to mimic the Vertx timer
            executorService.schedule(() -> handler.handle(PERIODIC_ID),
                                     inv.getArgument(0),
                                     TimeUnit.MILLISECONDS);
            return TIMER_ID;
        });
    }

    @Test
    public void schedulePeriodicTaskTest() {
        mockVertxTimer();

        final String msg = "Hello";
        long id = timerClient.schedulePeriodicTask(100, ctx -> ctx.log().info(msg));
        assertThat(id, is(PERIODIC_ID));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLogger).info(msgCaptor.capture());
        assertThat(msgCaptor.getValue(), is(msg));
    }

    @Test
    public void scheduleTimedPeriodicTaskTest() throws Throwable {
        mockVertxTimerForTimedPeriodicTask();

        final String msg = "Hi";
        AtomicLong id = timerClient.schedulePeriodicTask(500, 100, ctx -> ctx.log().info(msg));
        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        assertThat(id.get(), is(TIMER_ID)); // value is initially one-time timer ID which schedules periodic timer
        Mockito.verify(childLogger, Mockito.times(0)).info(msgCaptor.capture());

        Thread.sleep(2000);  // sleep 2 seconds so that periodic timer is triggered
        assertThat(id.get(), is(PERIODIC_ID));
        Mockito.verify(childLogger).info(msgCaptor.capture());
        assertThat(msgCaptor.getValue(), is(msg));
    }

    @Test
    public void timerTest() {
        mockVertxTimer();

        final String msg = "Hello";
        long id = timerClient.timer(100, ctx -> ctx.log().info(msg));
        assertThat(id, is(TIMER_ID));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLogger).info(msgCaptor.capture());
        assertThat(msgCaptor.getValue(), is(msg));
    }

    private DnpContextBuilder createBuilder() {
        return fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX));
    }
}
