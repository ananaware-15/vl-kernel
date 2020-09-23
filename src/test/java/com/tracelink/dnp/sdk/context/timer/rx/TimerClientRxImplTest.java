package com.tracelink.dnp.sdk.context.timer.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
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

        PowerMockito.when(vertx.setTimer(anyLong(), any())).thenAnswer(inv -> {
            Handler<Long> handler = inv.getArgument(1);
            handler.handle(TIMER_ID);
            return TIMER_ID;
        });

        PowerMockito.when(vertx.cancelTimer(anyLong())).thenReturn(true);
    }

    @Test
    public void schedulePeriodicTaskTest() {
        final String msg = "Hello";
        long id = timerClient.schedulePeriodicTask(100, ctx -> ctx.log().info(msg));
        assertThat(id, is(PERIODIC_ID));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(childLogger).info(msgCaptor.capture());
        assertThat(msgCaptor.getValue(), is(msg));
    }

    @Test
    public void timerTest() {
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
