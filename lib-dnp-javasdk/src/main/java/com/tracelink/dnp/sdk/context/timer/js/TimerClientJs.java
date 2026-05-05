package com.tracelink.dnp.sdk.context.timer.js;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
import com.tracelink.dnp.polyglot.Language;
import com.tracelink.dnp.polyglot.PolyglotContext;
import com.tracelink.dnp.polyglot.PolyglotExecutor;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJs;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

public class TimerClientJs {

    @VisibleForTesting
    static final String BAD_CALLBACK = "Timer callback must be a function";

    private static final long EXEC_TIMEOUT_MS = 120000L;
    private final TimerClientRx delegate;
    private final List<Long> timerIds = Lists.newArrayList();
    private DnpContextJs dnpContext;
    private ReferenceCountedEnvelope<? extends PolyglotContext> contextRef;
    private PolyglotExecutor executor;

    public TimerClientJs(TimerClientRx delegate) {
        this.delegate = delegate;
    }

    public void init(DnpContextJs dnpContext, ReferenceCountedEnvelope<? extends PolyglotContext> contextRef) {
        this.dnpContext = dnpContext;
        this.contextRef = contextRef;

        var moduleContext = ((DnpContextRxImpl) dnpContext.contextRx()).getModuleContext();
        var metricRegistry = ModuleCollection.getItem(moduleContext, MetricRegistry.class);
        this.executor = PolyglotExecutor.builder()
                .withLanguage(Language.JavaScript)
                .withMetricRegistry(metricRegistry)
                .build();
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
    public long schedulePeriodicTask(long delay, Value handler) {
        verifyCallback(handler);

        long id = delegate.schedulePeriodicTask(delay, ctx -> handlerAccept(ctx.log(), handler));
        contextRef.retain();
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
    public long schedulePeriodicTask(long initialDelay, long periodicDelay, Value handler) {
        verifyCallback(handler);

        long id = delegate.schedulePeriodicTask(initialDelay, periodicDelay,
                ctx -> handlerAccept(ctx.log(), handler)).get();
        contextRef.retain();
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
    public long timer(long delay, Value handler) {
        verifyCallback(handler);

        contextRef.retain();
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

    private void verifyCallback(Value handler) {
        if (contextRef == null) {
            throw new IllegalStateException("TimerClientJs not initialized");
        }
        if (handler == null || !handler.canExecute()) {
            throw new IllegalArgumentException(BAD_CALLBACK);
        }
    }

    private void handlerAccept(ContextLogger logger, Value handler) {
        handlerAccept(logger, handler, -1);
    }

    @SuppressWarnings("ResultOfMethodCallIgnored")
    private void handlerAccept(ContextLogger logger, Value handler, long timerId) {
        if (contextRef.isActive()) {
            var context = contextRef.contents();
            context.enter();
            try {
                logger = (logger instanceof ContextLoggerJs) ? logger : new ContextLoggerJs(logger);
                DnpContextJs dnpContextJs = new DnpContextJs(dnpContext, logger);
                executor.execute(context, EXEC_TIMEOUT_MS, handler, dnpContextJs)
                        .blockingGet();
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
            contextRef.release();
            timerIds.remove(id);
        }
    }

    @JsClass(displayName = "(context: OpusContext) => void")
    private static class TimerHandler {
    }
}
