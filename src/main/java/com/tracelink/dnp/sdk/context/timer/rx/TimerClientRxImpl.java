package com.tracelink.dnp.sdk.context.timer.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import io.vertx.reactivex.core.Vertx;

import java.util.function.Consumer;

public class TimerClientRxImpl implements TimerClientRx {

    private final Vertx vertx;
    private final ContextLogger logger;
    private final DnpContextRxImpl.DnpContextRxBuilder builder;

    /**
     * Construct new TimerClientRxImpl.
     *
     * @param builder - Context builder
     */
    public TimerClientRxImpl(DnpContextRxImpl.DnpContextRxBuilder builder) {
        this.vertx = builder.getVertx();
        this.logger = builder.getLogger();
        this.builder = builder;
    }

    @Override
    public long schedulePeriodicTask(long delay, Consumer<DnpContextRx> handler) {
        final var child = new ChildRunnable(logger, builder.copy(), handler);
        return vertx.setPeriodic(delay, id -> child.run());
    }

    @Override
    public long timer(long delay, Consumer<DnpContextRx> handler) {
        final var child = new ChildRunnable(logger, builder.copy(), handler);
        return vertx.setTimer(delay, id -> child.run());
    }

    @Override
    public boolean cancelTimer(long id) {
        return vertx.cancelTimer(id);
    }

    static class ChildRunnable implements Runnable {

        private final ContextLogger logger;
        private final DnpContextRxImpl.DnpContextRxBuilder builder;
        private final Consumer<DnpContextRx> handler;

        ChildRunnable(ContextLogger logger, DnpContextRxImpl.DnpContextRxBuilder builder,
                      Consumer<DnpContextRx> handler) {
            this.logger = logger;
            this.builder = builder;
            this.handler = handler;
        }

        @Override
        public void run() {
            DnpContextRx context = builder.withLogger(logger.createChildLogger()).build();
            handler.accept(context);
        }
    }
}
