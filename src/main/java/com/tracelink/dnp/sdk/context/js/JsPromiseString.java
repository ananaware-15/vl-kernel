package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsPromiseString extends JsPromiseBase<String> {

    public JsPromiseString(Single<String> source, ModuleContext moduleContext, ContextLogger logger) {
        super(source, moduleContext, logger);
    }

    @Override
    Value convertResponseToValue(String resp) {
        return Value.asValue(resp);
    }
}
