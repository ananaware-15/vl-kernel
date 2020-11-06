package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

import java.util.Map;

public class GraalContext {

    private final Context context;
    private final Map<Integer, Value> cachedSource = Maps.newConcurrentMap();

    GraalContext(Context context) {
        this.context = context;
    }

    public Value eval(Source source) {
        ThreadLocalSource.set(source);
        return cachedSource.computeIfAbsent(source.hashCode(), hash -> context.eval(source));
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
