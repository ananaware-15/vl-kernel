package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContext;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsPromiseAny<T> extends JsPromiseBase<T> {

    /**
     * Construct JsPromiseAny.
     *
     * @param source  - Source Single
     * @param context - Graal context
     * @param logger  - Logger
     */
    public JsPromiseAny(Single<T> source, GraalContext context, ContextLogger logger) {
        super(source, context, logger);
    }

    @Override
    Value convertResponseToValue(T resp) {
        return Value.asValue(resp);
    }
}
