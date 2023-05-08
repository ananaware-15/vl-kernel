package com.tracelink.dnp.sdk.graal;

import io.vertx.core.Handler;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import static org.junit.Assert.assertEquals;

public class GraalVertxTest {

    private Vertx delegate;
    private GraalVertx graalVertx;

    @Before
    public void beforeEach() {
        delegate = Mockito.mock(Vertx.class);
        graalVertx = new GraalVertx(delegate);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testMethods() {
        assertEquals(delegate, graalVertx.getDelegate());

        Handler<Void> action = Mockito.mock(Handler.class);
        Handler<Long> handler = Mockito.mock(Handler.class);
        long delay = 1000;
        long id = 42;

        graalVertx.runOnContext(action);
        Mockito.verify(delegate).runOnContext(action);

        graalVertx.setTimer(delay, handler);
        Mockito.verify(delegate).setTimer(delay, handler);

        graalVertx.setPeriodic(delay, handler);
        Mockito.verify(delegate).setPeriodic(delay, handler);

        graalVertx.cancelTimer(id);
        Mockito.verify(delegate).cancelTimer(id);
    }
}
