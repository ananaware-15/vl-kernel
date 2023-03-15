package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.utils.CachedSupplier;
import com.tracelink.dnp.utils.functional.Try;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import java.util.Arrays;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

public class PolyglotContextImpl implements PolyglotContext {

    private final Context context;
    private final Language language;
    private final ContextLogger logger;
    private final ReentrantLock contextLock = new ReentrantLock();
    private final AtomicReference<Boolean> closeOnLeave = new AtomicReference<>();
    private final CachedSupplier<Value> bindingsSupplier;
    private final CachedSupplier<PolyglotInterop> interopSupplier;

    PolyglotContextImpl(Context context, Language language, ContextLogger logger) {
        this.context = context;
        this.language = language;
        this.logger = logger;
        this.bindingsSupplier = new CachedSupplier<>(() -> context.getBindings(language.id()));
        this.interopSupplier = new CachedSupplier<>(() -> PolyglotInterop.builder()
                .withLanguage(language)
                .withContext(this)
                .withLogger(logger)
                .build());
    }

    /**
     * Returns a value that represents the top-most bindings of a language.
     *
     * @return Language bindings
     */
    public Value getBindings() {
        return bindingsSupplier.get();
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
     * Closes this context and frees up potentially allocated native resources.
     */
    @Override
    public void close(boolean cancelIfExecuting) {
        if (contextLock.isLocked()) {
            closeOnLeave.set(cancelIfExecuting);
        } else {
            context.close(cancelIfExecuting);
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
        logger.trace("Evaluating source [{}]", source.getSimpleName());
        return context.eval(source.getSource());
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
        logger.trace(() -> String.format("Executing source [%s] : %s %s",
                source.getSimpleName(), functionName, Arrays.toString(functionArgs)));

        return Try.of(() -> context.eval(source.getSource()))
                .filter(val -> !val.isNull())
                .filter(val -> val.getMemberKeys().contains(functionName))
                .mapException(ex -> ex instanceof NoSuchElementException
                        ? new UnsupportedOperationException("Unable to find JavaScript function: " + functionName)
                        : ex)
                .map(val -> val.getMember(functionName).execute(functionArgs));
    }
}
