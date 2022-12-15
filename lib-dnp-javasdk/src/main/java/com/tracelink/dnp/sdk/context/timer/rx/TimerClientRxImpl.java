package com.tracelink.dnp.sdk.context.timer.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.timer.TimerManager;
import com.tracelink.dnp.utils.functional.Try;

import io.micrometer.core.instrument.Timer;
import io.reactivex.Maybe;
import io.reactivex.internal.functions.Functions;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

public class TimerClientRxImpl implements TimerClientRx {

    private final Vertx vertx;
    private final DnpContextRxImpl context;

    /**
     * Construct new TimerClientRxImpl.
     *
     * @param vertx   - Vertx instance
     * @param context - Owning context
     */
    public TimerClientRxImpl(Vertx vertx, DnpContextRxImpl context) {
        this.vertx = vertx;
        this.context = context;
    }

    @Override
    public long schedulePeriodicTask(long delay, Consumer<DnpContextRx> handler) {
        checkDelay(delay);

        final var child = new ChildRunnable(context, handler);
        long timerId = vertx.setPeriodic(delay, child::run);
        return TimerManager.addTimer(timerId);
    }

    @Override
    public AtomicLong schedulePeriodicTask(long initialDelay, long periodicDelay, Consumer<DnpContextRx> handler) {
        checkDelay(periodicDelay);

        final var child = new ChildRunnable(context, handler);
        var result = new AtomicLong();

        long generatedTimerId;
        if (initialDelay < 1) {
            // Run immediately, then schedule the periodic timer
            generatedTimerId = 0;
            vertx.runOnContext(ign -> {
                child.run();
                long generatedPeriodicId = vertx.setPeriodic(periodicDelay, child::run);
                TimerManager.updateTimer(result.get(), generatedPeriodicId);
            });
        } else {
            // Schedule a one-time timer that schedules the handler periodically in turn.
            generatedTimerId = vertx.setTimer(initialDelay, timerId -> {
                child.run(timerId); // execute once before scheduling as execution is further delayed by periodicDelay
                long generatedPeriodicId = vertx.setPeriodic(periodicDelay, child::run);
                TimerManager.updateTimer(result.get(), generatedPeriodicId);
            });
        }

        result.set(TimerManager.addTimer(generatedTimerId));
        return result;
    }

    @Override
    public long timer(long delay, Consumer<DnpContextRx> handler) {
        final var child = new ChildRunnable(context, handler);
        long timerId;
        if (delay < 1) {
            // Run immediately
            timerId = 0;
            vertx.runOnContext(ign -> child.run());
        } else {
            timerId = vertx.setTimer(delay, child::run);
        }
        return TimerManager.addTimer(timerId);
    }

    @Override
    public boolean cancelTimer(long id) {
        return TimerManager.getTimer(id)
                .map(vertx::cancelTimer)
                .peek(ign -> TimerManager.removeTimer(id))
                .orElse(false);
    }

    private void checkDelay(long delay) {
        if (delay < 1) {
            throw new IllegalArgumentException("Cannot schedule a timer with delay < 1 ms");
        }
    }

    private static class ChildRunnable {

        private final DnpContextRxImpl context;
        private final Consumer<DnpContextRx> handler;

        ChildRunnable(DnpContextRxImpl context, Consumer<DnpContextRx> handler) {
            this.context = context;
            this.handler = handler;
        }

        public void run() {
            run(0);
        }

        @SuppressWarnings("ResultOfMethodCallIgnored")
        public void run(long id) {
            ContextLogger childLogger = context.log().createChildLogger();
            Timer.Sample sample = Timer.start();
            Maybe.fromCallable(() -> new DnpContextRxImpl(context, childLogger, sample))
                    .flatMap(ctx -> Try.run(() -> handler.accept(ctx)).toMaybe())
                    .subscribeOn(Schedulers.io())
                    .subscribe(Functions.emptyConsumer(),
                            ex -> childLogger.error("Timer [" + id + "] callback failed", ex),
                            Functions.EMPTY_ACTION);
        }
    }
}
