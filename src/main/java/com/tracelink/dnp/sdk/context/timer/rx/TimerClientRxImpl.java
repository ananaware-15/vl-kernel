package com.tracelink.dnp.sdk.context.timer.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

public class TimerClientRxImpl implements TimerClientRx {

    private final Vertx vertx;
    private final ContextLogger logger;
    private final DnpContextBuilder builder;

    /**
     * Construct new TimerClientRxImpl.
     *
     * @param builder - Context builder
     */
    public TimerClientRxImpl(DnpContextBuilder builder) {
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
    public AtomicLong schedulePeriodicTask(long initialDelay, long periodicDelay, Consumer<DnpContextRx> handler) {
        final var child = new ChildRunnable(logger, builder.copy(), handler);
        var result = new AtomicLong();

        // Schedule a one-time timer that schedules the handler periodically in turn.
        long generatedTimerId = vertx.setTimer(initialDelay, timerId -> {
            child.run(); // execute once before scheduling as execution is further delayed by periodicDelay
            long generatedPeriodicId = vertx.setPeriodic(periodicDelay, periodicId -> child.run());
            result.set(generatedPeriodicId);
        });

        result.set(generatedTimerId);
        return result;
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
        private final DnpContextBuilder builder;
        private final Consumer<DnpContextRx> handler;

        ChildRunnable(ContextLogger logger, DnpContextBuilder builder, Consumer<DnpContextRx> handler) {
            this.logger = logger;
            this.builder = builder;
            this.handler = handler;
        }

        @Override
        public void run() {
            builder.withLogger(logger.createChildLogger()).buildRx()
                .doOnSuccess(context -> handler.accept((DnpContextRx) context))
                .subscribe();
        }
    }
}
