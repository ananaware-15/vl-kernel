package com.tracelink.dnp.sdk.context.js;

import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsPromiseBoolean extends JsPromiseBase<Boolean> {

    public JsPromiseBoolean(Single<Boolean> source) {
        super(source);
    }

    @Override
    Value convertResponseToValue(Boolean resp) {
        return Value.asValue(resp);
    }
}
