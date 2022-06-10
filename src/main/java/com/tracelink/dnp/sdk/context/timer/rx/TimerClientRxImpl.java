package com.tracelink.dnp.sdk.context.timer.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.timer.TimerManager;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.internal.functions.Functions;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

public class TimerClientRxImpl implements TimerClientRx {

    private final Vertx vertx;
    private final Supplier<DnpContextRxImpl> contextSupplier;

    /**
     * Construct new TimerClientRxImpl.
     *
     * @param vertx           - Vertx instance
     * @param contextSupplier - Callback to get owning context
     */
    public TimerClientRxImpl(Vertx vertx, Supplier<DnpContextRxImpl> contextSupplier) {
        this.vertx = vertx;
        this.contextSupplier = contextSupplier;
    }

    @Override
    public long schedulePeriodicTask(long delay, Consumer<DnpContextRx> handler) {
        checkDelay(delay);

        final var child = new ChildRunnable(contextSupplier, handler);
        long timerId = vertx.setPeriodic(delay, child::run);
        return TimerManager.addTimer(timerId);
    }

    @Override
    public AtomicLong schedulePeriodicTask(long initialDelay, long periodicDelay, Consumer<DnpContextRx> handler) {
        checkDelay(periodicDelay);

        final var child = new ChildRunnable(contextSupplier, handler);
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
        final var child = new ChildRunnable(contextSupplier, handler);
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

        private final Supplier<DnpContextRxImpl> contextSupplier;
        private final Consumer<DnpContextRx> handler;

        ChildRunnable(Supplier<DnpContextRxImpl> contextSupplier, Consumer<DnpContextRx> handler) {
            this.contextSupplier = contextSupplier;
            this.handler = handler;
        }

        public void run() {
            run(0);
        }

        @SuppressWarnings("ResultOfMethodCallIgnored")
        public void run(long id) {
            DnpContextRxImpl contextImpl = contextSupplier.get();
            ContextLogger childLogger = contextImpl.log().createChildLogger();
            Maybe.fromCallable(() -> new DnpContextRxImpl(contextImpl, childLogger))
                    .flatMap(context -> Try.run(() -> handler.accept(context)).toMaybe())
                    .subscribeOn(Schedulers.io())
                    .subscribe(Functions.emptyConsumer(),
                            ex -> childLogger.error("Timer [" + id + "] callback failed", ex),
                            Functions.EMPTY_ACTION);
        }
    }
}
