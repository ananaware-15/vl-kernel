package com.tracelink.dnp.sdk.context.timer.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.networkadminclient.SolutionIdCache;
import io.reactivex.Maybe;
import io.vertx.core.Handler;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TimerClientRxImplTest extends ContextTestHelper {

    private static final long PERIODIC_ID = 1L;
    private static final long TIMER_ID = 2L;
    private ContextLogger childLogger;
    private TimerClientRx timerClient;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        childLogger = PowerMockito.mock(ContextLogger.class);
        PowerMockito.when(contextLogger.createChildLogger()).thenReturn(childLogger);

        DnpContextBuilder builder = createBuilder();
        timerClient = new TimerClientRxImpl(builder);

        PowerMockito.when(vertx.setPeriodic(anyLong(), any())).thenAnswer(inv -> {
            Handler<Long> handler = inv.getArgument(1);
            handler.handle(PERIODIC_ID);
            return PERIODIC_ID;
        });

        PowerMockito.when(vertx.cancelTimer(anyLong())).thenReturn(true);
    }

    @Test
    public void schedulePeriodicTaskTest() {
        mockVertxTimer(TIMER_ID);

        final String msg = "Hello";
        long id = timerClient.schedulePeriodicTask(100, ctx -> ctx.log().info(msg));
        assertThat(id, is(PERIODIC_ID));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLogger).info(msgCaptor.capture());
        assertThat(msgCaptor.getValue(), is(msg));
    }

    @Test
    public void scheduleTimedPeriodicTaskTest() throws Throwable {
        mockVertxTimerForTimedPeriodicTask(TIMER_ID, PERIODIC_ID);

        final String msg = "Hi";
        AtomicLong id = timerClient.schedulePeriodicTask(500, 100, ctx -> ctx.log().info(msg));
        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        assertThat(id.get(), is(TIMER_ID)); // value is initially one-time timer ID which schedules periodic timer
        Mockito.verify(childLogger, Mockito.times(0)).info(msgCaptor.capture());

        Thread.sleep(7000);  // sleep 7 seconds to ensure periodic timer is triggered
        assertThat(id.get(), is(PERIODIC_ID));
        Mockito.verify(childLogger, Mockito.times(2)).info(msgCaptor.capture());
        assertThat(msgCaptor.getValue(), is(msg));
    }

    @Test
    public void timerTest() {
        mockVertxTimer(TIMER_ID);

        final String msg = "Hello";
        long id = timerClient.timer(100, ctx -> ctx.log().info(msg));
        assertThat(id, is(TIMER_ID));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLogger).info(msgCaptor.capture());
        assertThat(msgCaptor.getValue(), is(msg));
    }

    private DnpContextBuilder createBuilder() {
        return fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
    }
}
