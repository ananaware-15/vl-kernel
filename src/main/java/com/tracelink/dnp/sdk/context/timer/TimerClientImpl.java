package com.tracelink.dnp.sdk.context.timer;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.timer.TimerClient;
import com.tracelink.dnp.sdk.context.DnpContextImpl;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.internal.functions.Functions;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

public class TimerClientImpl implements TimerClient {

    private final Vertx vertx;
    private final DnpContextImpl context;

    /**
     * Construct new TimerClientImpl.
     *
     * @param vertx   - Vertx instance
     * @param context - Owning context
     */
    public TimerClientImpl(Vertx vertx, DnpContextImpl context) {
        this.vertx = vertx;
        this.context = context;
    }

    @Override
    public long schedulePeriodicTask(long delay, Consumer<DnpContext> handler) {
        checkDelay(delay);

        final var child = new ChildRunnable(context, handler);
        long timerId = vertx.setPeriodic(delay, child::run);
        return TimerManager.addTimer(timerId);
    }

    @Override
    public AtomicLong schedulePeriodicTask(long initialDelay, long periodicDelay, Consumer<DnpContext> handler) {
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
    public long timer(long delay, Consumer<DnpContext> handler) {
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

        private final DnpContextImpl context;
        private final Consumer<DnpContext> handler;

        ChildRunnable(DnpContextImpl context, Consumer<DnpContext> handler) {
            this.context = context;
            this.handler = handler;
        }

        public void run() {
            run(0);
        }

        @SuppressWarnings("ResultOfMethodCallIgnored")
        public void run(long id) {
            ContextLogger childLogger = context.log().createChildLogger();
            Maybe.fromCallable(() -> new DnpContextImpl(context, childLogger))
                    .flatMap(ctx -> Try.run(() -> handler.accept(ctx)).toMaybe())
                    .subscribeOn(Schedulers.io())
                    .subscribe(Functions.emptyConsumer(),
                            ex -> childLogger.error("Timer [" + id + "] callback failed", ex),
                            Functions.EMPTY_ACTION);
        }
    }
}
