package com.tracelink.dnp.sdk.context.timer;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.timer.TimerClient;
import com.tracelink.dnp.sdk.context.DnpContextImpl;
import io.vertx.reactivex.core.Vertx;

import java.util.function.Consumer;

public class TimerClientImpl implements TimerClient {

    private final Vertx vertx;
    private final ContextLogger logger;
    private final DnpContextImpl.DnpContextBuilder builder;

    /**
     * Construct new TimerClientImpl.
     *
     * @param vertx   - VertX instance
     * @param logger  - Logger instance
     * @param builder - Context builder
     */
    public TimerClientImpl(Vertx vertx, ContextLogger logger, DnpContextImpl.DnpContextBuilder builder) {
        this.vertx = vertx;
        this.logger = logger;
        this.builder = builder;
    }

    @Override
    public long schedulePeriodicTask(long delay, Consumer<DnpContext> handler) {
        final var child = new ChildRunnable(logger, builder.copy(), handler);
        return vertx.setPeriodic(delay, id -> child.run());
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
        private final DnpContextImpl.DnpContextBuilder builder;
        private final Consumer<DnpContext> handler;

        ChildRunnable(ContextLogger logger, DnpContextImpl.DnpContextBuilder builder, Consumer<DnpContext> handler) {
            this.logger = logger;
            this.builder = builder;
            this.handler = handler;
        }

        @Override
        public void run() {
            DnpContext context = builder.withLogger(logger.createChildLogger()).build();
            handler.accept(context);
        }
    }
}
