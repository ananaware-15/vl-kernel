package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsPromiseValue extends JsPromiseBase<Value> {

    public JsPromiseValue(Single<Value> source, ContextLogger logger) {
        super(source, logger);
    }

    @Override
    Value convertResponseToValue(Value resp) {
        return resp;
    }
}
