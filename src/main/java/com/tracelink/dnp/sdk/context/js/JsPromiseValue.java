package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContext;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsPromiseValue extends JsPromiseBase<Value> {

    public JsPromiseValue(Single<Value> source, GraalContext context, ContextLogger logger) {
        super(source, context, logger);
    }

    @Override
    Value convertResponseToValue(Value resp) {
        return resp;
    }
}
