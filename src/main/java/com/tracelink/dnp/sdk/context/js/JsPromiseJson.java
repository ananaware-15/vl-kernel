package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.JsUtils;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;

public class JsPromiseJson extends JsPromiseBase<String> {

    public JsPromiseJson(Single<String> source, ModuleContext moduleContext) {
        super(source, moduleContext);
    }

    @Override
    Value convertResponseToValue(String resp) {
        return JsUtils.wrapObjectForJavaScript(resp);
    }
}
