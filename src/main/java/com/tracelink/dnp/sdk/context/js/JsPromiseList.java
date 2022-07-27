package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContext;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

import java.util.List;

public class JsPromiseList extends JsPromiseBase<List<String>> {

    public JsPromiseList(Single<List<String>> source, GraalContext context, ContextLogger logger) {
        super(source, context, logger);
    }

    @Override
    Value convertResponseToValue(List<String> resp) {
        return Value.asValue(resp);
    }
}
