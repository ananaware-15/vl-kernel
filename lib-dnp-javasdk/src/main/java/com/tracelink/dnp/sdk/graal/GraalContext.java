package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotInterop;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.utils.CachedSupplier;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import java.nio.file.Path;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

public class GraalContext implements PolyglotContext {

    private final Context context;
    private final ESModuleIO moduleIO;
    private final ContextLogger logger;
    private final ReentrantLock contextLock = new ReentrantLock();
    private final AtomicReference<Boolean> closeOnLeave = new AtomicReference<>();
    @SuppressWarnings({"FieldCanBeLocal", "unused"})
    private final GraalFunction<Object, Value> loadFunction;
    private final CachedSupplier<PolyglotInterop> interopSupplier;

    GraalContext(Context context,
                 ESModuleIO moduleIO,
                 ContextLogger logger,
                 GraalFunction<Object, Value> loadFunction) {
        this.context = context;
        this.moduleIO = moduleIO;
        this.logger = logger;
        this.loadFunction = loadFunction;
        this.interopSupplier = new CachedSupplier<>(() -> PolyglotInterop.builder()
                .withLanguage(Language.JavaScriptLegacy)
                .withContext(this)
                .withLogger(logger)
                .build());
    }

    @SuppressWarnings("UnusedReturnValue")
    public Value uncachedEval(GraalSource source) {
        return context.eval(source.getSource());
    }

    @Override
    public Value getBindings() {
        return context.getBindings(JsUtils.LANG);
    }

    public Value getBindings(String languageId) {
        return context.getBindings(languageId);
    }

    public Context getContext() {
        return context;
    }

    @Override
    public PolyglotInterop getInterop() {
        return interopSupplier.get();
    }

    /**
     * Explicitly enters the context on the current thread.
     * A context needs to be entered and left for any operation to be performed.
     */
    @Override
    public void enter() {
        contextLock.lock();
        context.enter();
    }

    /**
     * Explicitly leaves the context on the current thread. The context must be entered before calling this method.
     */
    @Override
    public void leave() {
        context.leave();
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
    public Value eval(GraalSource source) {
        String cwd = moduleIO.getCwd();
        try {
            Path dir = Path.of(source.getName()).toAbsolutePath().normalize().getParent();
            moduleIO.setCwd(dir.toString());
            moduleIO.setImportedFiles(source.getFiles());

            Value result;
            var bindings = context.getBindings(JsUtils.LANG);
            if (source.getName().equals(JsUtils.CODE_NAME)) {
                var loader = bindings.getMember("runtime").getMember("_loadScript");
                result = loader.execute(source.getName(), source.getCharacters());
            } else {
                logger.trace("Loading source [{}]", source.getSimpleName());
                var loader = bindings.getMember("runtime").getMember("_loadMain");
                result = loader.execute("file://" + source.getName(), source.getCharacters());
                logger.debug("Source [{}] loaded, referencing: {}", source.getSimpleName(), source.getFiles());
            }

            return result;
        } catch (Exception ex) {
            if (source.getName().equals(JsUtils.CODE_NAME)) {
                logger.debug("Failed to load source [" + source.getName() + "]", ex);
            } else {
                logger.error("Failed to load source [" + source.getName() + "]", ex);
            }
            throw ex;
        } finally {
            moduleIO.setCwd(cwd);
            moduleIO.setImportedFiles(Sets.newHashSet());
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
        return eval((GraalSource) source);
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
        return Try.run(context::enter)
                .map(ign -> eval(source))
                .filter(val -> !val.isNull())
                .filter(val -> val.getMemberKeys().contains(functionName))
                .mapException(ex -> ex instanceof NoSuchElementException
                        ? new UnsupportedOperationException("Unable to find JavaScript function: " + functionName)
                        : ex)
                .map(val -> val.getMember(functionName).execute(functionArgs))
                .andFinally(context::leave);
    }
}
