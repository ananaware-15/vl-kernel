package com.tracelink.dnp.sdk.context.js;

import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsPromiseValue extends JsPromiseBase<Value> {

    public JsPromiseValue(Single<Value> source) {
        super(source);
    }

    @Override
    Value convertResponseToValue(Value resp) {
        return resp;
    }
}
