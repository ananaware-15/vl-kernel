package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.utils.JsUtils;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

public class GraalContext {

    private final Context context;
    private final ESModuleIO moduleIO;
    private final Map<Integer, Value> cachedSource = Maps.newConcurrentMap();
    private final ReentrantLock contextLock = new ReentrantLock();

    GraalContext(Context context, ESModuleIO moduleIO) {
        this.context = context;
        this.moduleIO = moduleIO;
    }

    /**
     * Evaluates a source object by using the {@linkplain Source#getLanguage() language} specified in the source.
     *
     * @param source - The source to evaluate
     * @return The evaluation result
     */
    public Value eval(Source source) {

        return cachedSource.computeIfAbsent(source.hashCode(), hash -> {
            String cwd = moduleIO.getCwd();
            try {
                Path dir = Path.of(source.getName()).toAbsolutePath().normalize().getParent();
                moduleIO.setCwd(dir.toString());
                var bindings = context.getBindings(JsUtils.LANG);
                if (source.getName().equals(JsUtils.CODE_NAME)) {
                    var loader = bindings.getMember("runtime").getMember("_loadScript");
                    return loader.execute(source.getName(), source.getCharacters());
                } else {
                    var loader = bindings.getMember("runtime").getMember("_loadMain");
                    return loader.execute("file://" + source.getName(), source.getCharacters());
                }
            } finally {
                moduleIO.setCwd(cwd);
            }
        });
    }

    public Value uncachedEval(Source source) {
        return context.eval(source);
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
     *
     * @param logger - Context logger
     */
    public void enter(ContextLogger logger) {
        logger.info("GraalContext: contextLock.lock()...");
        contextLock.lock();
        logger.info("GraalContext: context.enter()...");
        context.enter();
    }

    /**
     * Explicitly leaves the context on the current thread. The context must be entered before calling this method.
     *
     * @param logger - Context logger
     */
    public void leave(ContextLogger logger) {
        context.leave();
        logger.info("GraalContext: context.leave()");
        contextLock.unlock();
        logger.info("GraalContext: contextLock.unlock()");
    }

    public void close() {
        context.close();
        cachedSource.clear();
    }
}
