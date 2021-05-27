package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.utils.JsUtils;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsPromiseJson extends JsPromiseBase<String> {

    public JsPromiseJson(Single<String> source, GraalContext context, ContextLogger logger) {
        super(source, context, logger);
    }

    @Override
    Value convertResponseToValue(String resp) {
        return JsUtils.wrapObjectForJavaScript(resp);
    }
}
