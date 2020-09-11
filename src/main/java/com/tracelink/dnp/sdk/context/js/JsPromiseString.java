package com.tracelink.dnp.sdk.context.js;

import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsPromiseString extends JsPromiseBase<String> {

    public JsPromiseString(Single<String> source) {
        super(source);
    }

    @Override
    Value convertResponseToValue(String resp) {
        return Value.asValue(resp);
    }
}
