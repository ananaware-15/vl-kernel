package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsPromiseValue extends JsPromiseBase<Value> {

    public JsPromiseValue(Single<Value> source, ModuleContext moduleContext, ContextLogger logger) {
        super(source, moduleContext, logger);
    }

    @Override
    Value convertResponseToValue(Value resp) {
        return resp;
    }
}
