package com.tracelink.dnp.sdk.context.timer.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.timer.TimerManager;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.internal.functions.Functions;
import io.reactivex.schedulers.Schedulers;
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
        long timerId = vertx.setPeriodic(delay, child::run);
        return TimerManager.addTimer(timerId);
    }

    @Override
    public AtomicLong schedulePeriodicTask(long initialDelay, long periodicDelay, Consumer<DnpContextRx> handler) {
        final var child = new ChildRunnable(logger, builder.copy(), handler);
        var result = new AtomicLong();

        // Schedule a one-time timer that schedules the handler periodically in turn.
        long generatedTimerId = vertx.setTimer(initialDelay, timerId -> {
            child.run(timerId); // execute once before scheduling as execution is further delayed by periodicDelay
            long generatedPeriodicId = vertx.setPeriodic(periodicDelay, child::run);
            TimerManager.updateTimer(result.get(), generatedPeriodicId);
        });

        result.set(TimerManager.addTimer(generatedTimerId));
        return result;
    }

    @Override
    public long timer(long delay, Consumer<DnpContextRx> handler) {
        final var child = new ChildRunnable(logger, builder.copy(), handler);
        long timerId = vertx.setTimer(delay, child::run);
        return TimerManager.addTimer(timerId);
    }

    @Override
    public boolean cancelTimer(long id) {
        return TimerManager.getTimer(id)
                .map(vertx::cancelTimer)
                .peek(ign -> TimerManager.removeTimer(id))
                .orElse(false);
    }

    private static class ChildRunnable {

        private final ContextLogger logger;
        private final DnpContextBuilder builder;
        private final Consumer<DnpContextRx> handler;

        ChildRunnable(ContextLogger logger, DnpContextBuilder builder, Consumer<DnpContextRx> handler) {
            this.logger = logger;
            this.builder = builder;
            this.handler = handler;
        }

        @SuppressWarnings("ResultOfMethodCallIgnored")
        public void run(long id) {
            ContextLogger childLogger = logger.createChildLogger();
            builder.withLogger(childLogger).buildRx()
                    .flatMap(context -> Try.run(() -> handler.accept((DnpContextRx) context)).toMaybe())
                    .subscribeOn(Schedulers.io())
                    .subscribe(Functions.emptyConsumer(),
                            ex -> childLogger.error("Timer [" + id + "] callback failed", ex),
                            Functions.EMPTY_ACTION);
        }
    }
}
