package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContext;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsPromiseBoolean extends JsPromiseBase<Boolean> {

    public JsPromiseBoolean(Single<Boolean> source, GraalContext context, ContextLogger logger) {
        super(source, context, logger);
    }

    @Override
    Value convertResponseToValue(Boolean resp) {
        return Value.asValue(resp);
    }
}
