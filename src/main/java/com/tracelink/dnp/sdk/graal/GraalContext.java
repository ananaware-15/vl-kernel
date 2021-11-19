package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalEngine.GraalFunction;
import com.tracelink.dnp.sdk.models.Cancelable;
import com.tracelink.dnp.sdk.utils.JsUtils;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import java.io.Closeable;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

public class GraalContext implements Cancelable {

    private final Context context;
    private final ESModuleIO moduleIO;
    private final ContextLogger logger;
    private final Map<String, CacheEntry> cachedSource = Maps.newConcurrentMap();
    private final ReentrantLock contextLock = new ReentrantLock();

    @SuppressWarnings("FieldCanBeLocal")
    private final GraalFunction<Object, Value> loadFunction;

    GraalContext(Context context,
                 ESModuleIO moduleIO,
                 ContextLogger logger,
                 GraalFunction<Object, Value> loadFunction) {
        this.context = context;
        this.moduleIO = moduleIO;
        this.logger = logger;
        this.loadFunction = loadFunction;
    }

    /**
     * Evaluates a source object by using the {@linkplain Source#getLanguage() language} specified in the source.
     *
     * @param source - The source to evaluate
     * @return The evaluation result
     */
    public Value eval(GraalSource source) {
        return source.getName().equals(JsUtils.CODE_NAME)
                ? evalSource(source)
                : cachedSource.compute(source.getName(), (name, existing) -> evalSource(existing, source)).value;
    }

    public Value uncachedEval(GraalSource source) {
        return context.eval(source.getSource());
    }

    public Value getBindings(String languageId) {
        return context.getBindings(languageId);
    }

    public Context getContext() {
        return context;
    }

    /**
     * Explicitly enters the context on the current thread.
     * A context needs to be entered and left for any operation to be performed.
     */
    public void enter() {
        contextLock.lock();
        context.enter();
    }

    /**
     * Explicitly leaves the context on the current thread. The context must be entered before calling this method.
     */
    public void leave() {
        context.leave();
        contextLock.unlock();
    }

    /**
     * Closes this context and frees up potentially allocated native resources.
     */
    @Override
    public void close(boolean cancelIfExecuting) {
        context.close(cancelIfExecuting);
        cachedSource.clear();
        logger.info("BUGBUG Closed GraalContext {}, cancelIfExecuting={}", this.hashCode(), cancelIfExecuting);
    }

    private CacheEntry evalSource(CacheEntry existing, GraalSource source) {
        if (Objects.isNull(existing) || !existing.getId().equals(source.getId())) {
            return new CacheEntry(source, evalSource(source));
        } else {
            return existing;
        }
    }

    private Value evalSource(GraalSource source) {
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
            logger.error("Failed to load source [" + source.getName() + "]", ex);
            throw ex;
        } finally {
            moduleIO.setCwd(cwd);
            moduleIO.setImportedFiles(Sets.newHashSet());
        }
    }

    private static class CacheEntry {
        private final String id;
        private final Value value;

        public CacheEntry(GraalSource source, Value value) {
            this.id = source.getId();
            this.value = value;
        }

        String getId() {
            return id;
        }
    }
}
