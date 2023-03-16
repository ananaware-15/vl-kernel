package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class EmptyPromise extends Promise<String> {

    /**
     * Construct EmptyPromise.
     *
     * @param context - Polyglot context
     * @param logger  - Logger
     * @param source  - Source single
     */
    public EmptyPromise(PolyglotContext context, ContextLogger logger, Completable source) {
        super(context, logger, source.andThen(Single.just("")));
    }

    @Override
    Value convertResponseToValue(String resp) {
        return Value.asValue(null);
    }
}
