package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.reactivex.Single;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Value;

public class StringPromise extends Promise<String> {

    public StringPromise(Value promiseBinding, ContextLogger logger, Single<String> source) {
        super(promiseBinding, logger, source);
    }

    @Override
    Value convertResponseToValue(String resp) {
        return Value.asValue(resp);
    }
}
