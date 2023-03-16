package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class BooleanPromise extends Promise<Boolean> {

    /**
     * Construct BooleanPromise.
     *
     * @param context - Polyglot context
     * @param logger  - Logger
     * @param source  - Source single
     */
    public BooleanPromise(PolyglotContext context, ContextLogger logger, Single<Boolean> source) {
        super(context, logger, source);
    }

    @Override
    Value convertResponseToValue(Boolean resp) {
        return Value.asValue(resp);
    }
}
