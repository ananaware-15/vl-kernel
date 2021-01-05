package com.tracelink.dnp.sdk.context.timer;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.timer.TimerClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

public class TimerClientImpl implements TimerClient {

    private final Vertx vertx;
    private final ContextLogger logger;
    private final DnpContextBuilder builder;

    /**
     * Construct new TimerClientImpl.
     *
     * @param builder - Context builder
     */
    public TimerClientImpl(DnpContextBuilder builder) {
        this.vertx = builder.getVertx();
        this.logger = builder.getLogger();
        this.builder = builder;
    }

    @Override
    public long schedulePeriodicTask(long delay, Consumer<DnpContext> handler) {
        final var child = new ChildRunnable(logger, builder.copy(), handler);
        return vertx.setPeriodic(delay, id -> child.run());
    }

    @Override
    public ScheduleTimedPeriodicTaskResult schedulePeriodicTask(long initialDelay,
                                                                long period,
                                                                Consumer<DnpContext> handler) {
        final var child = new ChildRunnable(logger, builder.copy(), handler);
        var result = new ScheduleTimedPeriodicTaskResult();

        // Schedule a one-time timer that schedules the handler periodically in turn.
        long generatedTimerId = vertx.setTimer(initialDelay, timerId -> {
            long generatedPeriodicId = vertx.setPeriodic(period, periodicId -> child.run());
            result.setId(generatedPeriodicId);
        });

        return result.withId(generatedTimerId);
    }

    @Override
    public long timer(long delay, Consumer<DnpContext> handler) {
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
        private final Consumer<DnpContext> handler;

        ChildRunnable(ContextLogger logger, DnpContextBuilder builder, Consumer<DnpContext> handler) {
            this.logger = logger;
            this.builder = builder;
            this.handler = handler;
        }

        @Override
        public void run() {
            builder.withLogger(logger.createChildLogger()).buildNonRx()
                    .doOnSuccess(context -> handler.accept((DnpContext) context))
                    .subscribe();
        }
    }
}
