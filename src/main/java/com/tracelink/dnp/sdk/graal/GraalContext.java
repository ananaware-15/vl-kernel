package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import java.nio.file.Path;
import java.util.Map;

public class GraalContext {

    private final Context context;
    private final ESModuleIO moduleIO;
    private final Map<Integer, Value> cachedSource = Maps.newConcurrentMap();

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
                return context.eval(source);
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

    public void close() {
        context.close();
        cachedSource.clear();
    }
}
