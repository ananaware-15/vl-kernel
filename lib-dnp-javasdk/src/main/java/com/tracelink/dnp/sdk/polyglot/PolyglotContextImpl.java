package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.api.context.logging.ContextLogger;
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
    private final String languageId;
    private final ContextLogger logger;
    private final ReentrantLock contextLock = new ReentrantLock();
    private final AtomicReference<Boolean> closeOnLeave = new AtomicReference<>();

    PolyglotContextImpl(Context context, Language language, ContextLogger logger) {
        this.context = context;
        this.languageId = language.id();
        this.logger = logger;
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
     * @param source         - The source to evaluate
     * @param functionName   - The function to execute
     * @param functionParams - Function parameters
     * @return The execute result
     */
    @Override
    public Try<Value> execute(PolyglotSource source, String functionName, Object... functionParams) {
        logger.trace(() -> String.format("Executing source [%s] : %s %s",
                source.getSimpleName(), functionName, Arrays.toString(functionParams)));

        return Try.of(() -> context.eval(source.getSource()))
                .filter(val -> !val.isNull())
                .filter(val -> val.getMemberKeys().contains(functionName))
                .mapException(ex -> ex instanceof NoSuchElementException
                        ? new UnsupportedOperationException("Unable to find JavaScript function: " + functionName)
                        : ex)
                .map(val -> val.getMember(functionName).execute(functionParams));
    }
}
