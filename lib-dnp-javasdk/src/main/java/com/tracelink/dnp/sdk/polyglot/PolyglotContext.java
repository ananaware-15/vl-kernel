package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.sdk.models.Cancelable;
import com.tracelink.dnp.utils.functional.Try;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

public interface PolyglotContext extends Cancelable {

    /**
     * Returns a value that represents the top-most bindings of a language.
     *
     * @return Language bindings
     */
    Value getBindings();

    /**
     * Get a PolyglotInterop to use with this context.
     *
     * @return PolyglotInterop
     */
    PolyglotInterop getInterop();

    /**
     * Explicitly enters the context on the current thread.
     */
    void enter();

    /**
     * Explicitly leaves the context on the current thread. The context must be entered before calling this method.
     */
    void leave();

    /**
     * Use this method to interrupt this context. The interruption is non-destructive meaning the
     * context is still usable after this method finishes. Please note that guest finally blocks are
     * executed during interrupt. A context thread may not be interruptable if it uses
     * non-interruptable waiting or executes non-interruptable host code.
     */
    void interrupt();

    /**
     * Closes this context and frees up potentially allocated native resources.
     *
     * @param cancelIfExecuting - If true then currently executing contexts will be cancelled,
     *                          else an IllegalStateException is thrown.
     */
    void close(boolean cancelIfExecuting);

    /**
     * Parses but does not evaluate a given source by using the language specified in the source and
     * returns a value that can be executed.
     *
     * @param source - The source to parse
     * @return The parse result
     */
    Value parse(PolyglotSource source);

    /**
     * Evaluates a source object by using the {@linkplain Source#getLanguage() language} specified in the source.
     *
     * @param source - The source to evaluate
     * @return The evaluation result
     */
    Value eval(PolyglotSource source);

    /**
     * Evaluates a source object by using the {@linkplain Source#getLanguage() language} specified in the source and
     * then call the function specifiedm passing in the given parameter.
     *
     * @param source       - The source to evaluate
     * @param functionName - The function to execute
     * @param functionArgs - Function arguments
     * @return The execute result
     */
    Try<Value> execute(PolyglotSource source, String functionName, Object... functionArgs);
}
