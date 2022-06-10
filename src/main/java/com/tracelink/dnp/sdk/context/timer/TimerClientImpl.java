package com.tracelink.dnp.sdk.context.timer;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.timer.TimerClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.DnpContextImpl;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.internal.functions.Functions;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

public class TimerClientImpl implements TimerClient {

    private final Vertx vertx;
    private final Supplier<DnpContextImpl> contextSupplier;

    /**
     * Construct new TimerClientImpl.
     *
     * @param vertx           - Vertx instance
     * @param contextSupplier - Callback to get owning context
     */
    public TimerClientImpl(Vertx vertx, Supplier<DnpContextImpl> contextSupplier) {
        this.vertx = vertx;
        this.contextSupplier = contextSupplier;
    }

    @Override
    public long schedulePeriodicTask(long delay, Consumer<DnpContext> handler) {
        checkDelay(delay);

        final var child = new ChildRunnable(contextSupplier, handler);
        long timerId = vertx.setPeriodic(delay, child::run);
        return TimerManager.addTimer(timerId);
    }

    @Override
    public AtomicLong schedulePeriodicTask(long initialDelay, long periodicDelay, Consumer<DnpContext> handler) {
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
    public long timer(long delay, Consumer<DnpContext> handler) {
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

        private final Supplier<DnpContextImpl> contextSupplier;
        private final Consumer<DnpContext> handler;

        ChildRunnable(Supplier<DnpContextImpl> contextSupplier, Consumer<DnpContext> handler) {
            this.contextSupplier = contextSupplier;
            this.handler = handler;
        }

        public void run() {
            run(0);
        }

        @SuppressWarnings("ResultOfMethodCallIgnored")
        public void run(long id) {
            DnpContextImpl contextImpl = contextSupplier.get();
            ContextLogger childLogger = contextImpl.log().createChildLogger();
            Maybe.fromCallable(() -> new DnpContextImpl(contextImpl, childLogger))
                    .flatMap(context -> Try.run(() -> handler.accept(context)).toMaybe())
                    .subscribeOn(Schedulers.io())
                    .subscribe(Functions.emptyConsumer(),
                            ex -> childLogger.error("Timer [" + id + "] callback failed", ex),
                            Functions.EMPTY_ACTION);
        }
    }
}
