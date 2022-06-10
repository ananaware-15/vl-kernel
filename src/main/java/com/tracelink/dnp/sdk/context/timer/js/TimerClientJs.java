package com.tracelink.dnp.sdk.context.timer.js;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import org.graalvm.polyglot.HostAccess;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

public class TimerClientJs {

    private final TimerClientRx delegate;
    private final Supplier<DnpContextJs> contextSupplier;
    private final List<Long> timerIds = Lists.newArrayList();
    private ReferencedObject<GraalContext> graalContextRef;

    public TimerClientJs(TimerClientRx delegate, Supplier<DnpContextJs> contextSupplier) {
        this.delegate = delegate;
        this.contextSupplier = contextSupplier;
    }

    public void init(ReferencedObject<GraalContext> graalContextRef) {
        this.graalContextRef = graalContextRef;
    }

    /**
     * Set a periodic timer to fire every <code>delay</code> milliseconds, at which point <code>handler</code> will be
     * called with the context that create the timer.
     *
     * @param delay   - The delay in milliseconds, after which the timer will fire
     * @param handler - The handler that will be called when the timer fires
     * @return The unique ID of the timer
     */
    @JsFunction(description = "Set a periodic timer to fire every [delay] milliseconds",
            parameters = {
                    @JsParameter(
                            type = Long.class,
                            name = "delay",
                            description = "The delay in milliseconds, after which the timer will fire"
                    ),
                    @JsParameter(
                            type = TimerHandler.class,
                            name = "handler",
                            description = "The handler that will be called when the timer fires"
                    )
            },
            returnType = @JsReturnType(
                    type = Long.class,
                    description = "Timer ID"
            ))
    @HostAccess.Export
    public long schedulePeriodicTask(long delay, Consumer<DnpContextJs> handler) {
        checkContext();

        long id = delegate.schedulePeriodicTask(delay, ctx -> handlerAccept(ctx.log(), handler));
        graalContextRef.retain();
        timerIds.add(id);
        return id;
    }

    /**
     * Set a periodic timer to fire immediately and then every <code>period</code> milliseconds after an initial delay
     * of <code>delay</code>, at which point <code>handler</code> will be called with the context that create the timer.
     *
     * @param initialDelay  - The delay in milliseconds, after which the timer will start firing
     * @param periodicDelay - The interval at which the timer will fire after the initial delay
     * @param handler       - The handler that will be called when the timer fires
     * @return The unique ID of the timer
     */
    @JsFunction(description = "Set a periodic timer to fire immediately and then every [delay] milliseconds",
            parameters = {
                    @JsParameter(
                            type = Long.class,
                            name = "initialDelay",
                            description = "The delay in milliseconds, after which the timer will start firing"
                    ),
                    @JsParameter(
                            type = Long.class,
                            name = "periodicDelay",
                            description = "The interval at which the timer will fire after the initial delay"
                    ),
                    @JsParameter(
                            type = TimerHandler.class,
                            name = "handler",
                            description = "The handler that will be called when the timer fires"
                    )
            },
            returnType = @JsReturnType(
                    type = Long.class,
                    description = "Timer ID"
            ))
    @HostAccess.Export
    public long schedulePeriodicTask(long initialDelay, long periodicDelay, Consumer<DnpContextJs> handler) {
        checkContext();

        long id = delegate.schedulePeriodicTask(initialDelay, periodicDelay,
                ctx -> handlerAccept(ctx.log(), handler)).get();
        graalContextRef.retain();
        timerIds.add(id);
        return id;
    }

    /**
     * Set a one-shot timer to fire after <code>delay</code> milliseconds, at which point <code>handler</code> will be
     * called with the context that create the timer.
     *
     * @param delay   - The delay in milliseconds, after which the timer will fire
     * @param handler - The handler that will be called when the timer fires
     * @return The unique ID of the timer
     */
    @JsFunction(description = "Set a one-shot timer to fire after [delay] milliseconds",
            parameters = {
                    @JsParameter(
                            type = Long.class,
                            name = "delay",
                            description = "The delay in milliseconds, after which the timer will fire"
                    ),
                    @JsParameter(
                            type = TimerHandler.class,
                            name = "handler",
                            description = "The handler that will be called when the timer fires"
                    )
            },
            returnType = @JsReturnType(
                    type = Long.class,
                    description = "Timer ID"
            ))
    @HostAccess.Export
    public long timer(long delay, Consumer<DnpContextJs> handler) {
        checkContext();

        graalContextRef.retain();
        AtomicLong idRef = new AtomicLong();
        long id = delegate.timer(delay, ctx -> handlerAccept(ctx.log(), handler, idRef.get()));
        idRef.set(id);
        timerIds.add(id);
        return id;
    }

    /**
     * Cancels the timer with the specified <code>id</code>.
     *
     * @param timerId - The id of the timer to cancel
     * @return true if the timer was successfully cancelled, or false if the timer does not exist.
     */
    @JsFunction(description = "Cancels the timer with the specified [timerId]",
            parameters = {
                    @JsParameter(
                            type = Long.class,
                            name = "timerId",
                            description = "The id of the timer to cancel"
                    )
            },
            returnType = @JsReturnType(
                    type = Boolean.class,
                    description = "true if the timer was successfully cancelled, or false if the timer does not exist"
            ))
    @HostAccess.Export
    public boolean cancelTimer(long timerId) {
        releaseTimer(timerId);
        return delegate.cancelTimer(timerId);
    }

    private void checkContext() {
        if (Objects.isNull(graalContextRef)) {
            throw new IllegalStateException("TimerClientJs not initialized");
        }
    }

    private void handlerAccept(ContextLogger logger, Consumer<DnpContextJs> handler) {
        handlerAccept(logger, handler, -1);
    }

    private void handlerAccept(ContextLogger logger, Consumer<DnpContextJs> handler, long timerId) {
        if (graalContextRef.isActive()) {
            var context = graalContextRef.data();
            context.enter();
            try {
                logger = (logger instanceof ContextLoggerJs) ? logger : new ContextLoggerJs(logger);
                DnpContextJs dnpContextJs = new DnpContextJs(contextSupplier.get(), logger);
                handler.accept(dnpContextJs);
            } finally {
                context.leave();
                releaseTimer(timerId);
            }
        } else {
            timerIds.remove(timerId);
        }
    }

    private void releaseTimer(long id) {
        if (timerIds.contains(id)) {
            graalContextRef.release();
            timerIds.remove(id);
        }
    }

    @JsClass(displayName = "(context: OpusContext) => void")
    private static class TimerHandler {
    }
}
