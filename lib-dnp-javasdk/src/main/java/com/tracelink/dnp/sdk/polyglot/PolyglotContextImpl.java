package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.CachedSupplier;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

public class PolyglotContextImpl implements PolyglotContext {

    protected static final String METRIC_PREFIX = "polyglot.context.";

    private final Context context;
    private final Language language;
    private final ContextLogger logger;
    private final MetricRegistry metricRegistry;

    private final ReentrantLock contextLock = new ReentrantLock();
    private final AtomicReference<Boolean> closeOnLeave = new AtomicReference<>();
    private final CachedSupplier<PolyglotInterop> interopSupplier;

    PolyglotContextImpl(Context context, Language language, MetricRegistry metricRegistry, ContextLogger logger) {
        this.context = context;
        this.language = language;
        this.metricRegistry = metricRegistry;
        this.logger = logger;
        this.interopSupplier = new CachedSupplier<>(() -> PolyglotInterop.builder()
                .withLanguage(language)
                .withContext(this)
                .withLogger(logger)
                .build());
        logger.trace("Polyglot context created [{}]", this.hashCode());
    }

    /**
     * Returns a value that represents the top-most bindings of a language.
     *
     * @return Language bindings
     */
    public Value getBindings() {
        return context.getBindings(language.id());
    }

    /**
     * Get a PolyglotInterop to use with this context.
     *
     * @return PolyglotInterop
     */
    public PolyglotInterop getInterop() {
        return interopSupplier.get();
    }

    /**
     * Explicitly enters the context on the current thread.
     * A context needs to be entered and left for any operation to be performed.
     */
    public void enter() {
        contextLock.lock();
    }

    /**
     * Explicitly leaves the context on the current thread. The context must be entered before calling this method.
     */
    public void leave() {
        contextLock.unlock();

        if (!contextLock.isLocked()) {
            Boolean cancelIfExecuting = closeOnLeave.getAndSet(null);
            if (Objects.nonNull(cancelIfExecuting)) {
                close(cancelIfExecuting);
            }
        }
    }

    /**
     * Use this method to interrupt this context. The interruption is non-destructive meaning the
     * context is still usable after this method finishes. Please note that guest finally blocks are
     * executed during interrupt. A context thread may not be interruptable if it uses
     * non-interruptable waiting or executes non-interruptable host code.
     */
    public void interrupt() {
        Try.run(() -> context.interrupt(Duration.ofMillis(100)))
                .onFailure(ex -> {
                    logger.warn("Failed to interrupt polyglot execution", ex);
                    if (ex instanceof TimeoutException) {
                        // The interrupt was not successful, force close the context
                        closeContext(true);
                    }
                });
    }

    /**
     * Closes this context and frees up potentially allocated native resources.
     */
    @Override
    public void close(boolean cancelIfExecuting) {
        if (contextLock.isLocked()) {
            closeOnLeave.set(cancelIfExecuting);
        } else {
            closeContext(cancelIfExecuting);
        }
    }

    /**
     * Parses but does not evaluate a given source by using the language specified in the source and
     * returns a value that can be executed.
     *
     * @param source - The source to parse
     * @return The parse result
     */
    @Override
    public Value parse(PolyglotSource source) {
        Timer.Sample sample = Timer.start();
        try {
            return context.parse(source.getSource());
        } finally {
            Map<String, String> tags = Map.of(
                    "name", source.getName(),
                    "language", source.getLanguage().name());
            Timer timer = metricRegistry.timer(METRIC_PREFIX + "parse", tags);
            sample.stop(timer);
        }
    }

    /**
     * Evaluates a source object by using the {@linkplain Source#getLanguage() language} specified in the source.
     *
     * @param source - The source to evaluate
     * @return The evaluation result
     */
    @Override
    public Value eval(PolyglotSource source) {
        Timer.Sample sample = Timer.start();
        try {
            return context.eval(source.getSource());
        } finally {
            Map<String, String> tags = Map.of(
                    "name", source.getName(),
                    "language", source.getLanguage().name());
            Timer timer = metricRegistry.timer(METRIC_PREFIX + "eval", tags);
            sample.stop(timer);
        }
    }

    /**
     * Evaluates a source object by using the {@linkplain Source#getLanguage() language} specified in the source and
     * then call the function specifiedm passing in the given parameter.
     *
     * @param source       - The source to evaluate
     * @param functionName - The function to execute
     * @param functionArgs - Function arguments
     * @return The execute result
     */
    @Override
    public Try<Value> execute(PolyglotSource source, String functionName, Object... functionArgs) {
        Timer.Sample sample = Timer.start();
        return Try.of(() -> {
            context.enter();

            Value eval = context.eval(source.getSource());
            Optional<Value> jsFunction = Optional.ofNullable(eval.getMember(functionName));
            if (jsFunction.isPresent()) {
                return jsFunction.get().execute(functionArgs);
            } else {
                throw new UnsupportedOperationException("Unable to find JavaScript function: " + functionName);
            }
        }).andFinally(context::leave).andFinally(() -> {
            Map<String, String> tags = Map.of(
                    "name", source.getName(),
                    "language", source.getLanguage().name());
            Timer timer = metricRegistry.timer(METRIC_PREFIX + "execute", tags);
            sample.stop(timer);
        });
    }

    private void closeContext(boolean cancelIfExecuting) {
        Try.run(() -> context.close(cancelIfExecuting))
                .onSuccess(() ->
                        logger.trace("Polyglot context closed [{}] (cancel={})", hashCode(), cancelIfExecuting))
                .onFailure(ex ->
                        logger.warn("Failed to close polyglot context [" + hashCode() + "]", ex));
    }
}
