package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.JsWrapper;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsPromiseJson extends JsPromiseBase<String> {

    private final JsWrapper jsWrapper;

    public JsPromiseJson(Single<String> source, GraalContext context, ContextLogger logger) {
        super(source, context, logger);
        this.jsWrapper = new JsWrapper().init(context);
    }

    @Override
    Value convertResponseToValue(String resp) {
        return jsWrapper.wrapJsonForJavaScript(resp);
    }
}
