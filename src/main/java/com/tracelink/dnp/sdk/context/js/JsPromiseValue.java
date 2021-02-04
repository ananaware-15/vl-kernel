package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsPromiseValue extends JsPromiseBase<Value> {

    public JsPromiseValue(Single<Value> source, ModuleContext moduleContext) {
        super(source, moduleContext);
    }

    @Override
    Value convertResponseToValue(Value resp) {
        return resp;
    }
}
