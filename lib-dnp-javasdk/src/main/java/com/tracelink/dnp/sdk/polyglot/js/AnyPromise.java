package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class AnyPromise<T> extends Promise<T> {

    /**
     * Construct AnyPromise.
     *
     * @param context - Polyglot context
     * @param logger  - Logger
     * @param source  - Source single
     */
    public AnyPromise(PolyglotContext context, ContextLogger logger, Single<T> source) {
        super(context, logger, source);
    }

    @Override
    Value convertResponseToValue(T resp) {
        return Value.asValue(resp);
    }
}
